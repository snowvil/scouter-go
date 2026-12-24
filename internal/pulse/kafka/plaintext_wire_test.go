package kafka

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"io"
	"net"
	"os"
	"sync"
	"testing"
	"time"
)

const plaintextWireGolden = "testdata/plaintext-wire.json"

// TestPlaintextWireUnchanged compares every byte a producer without TLS and
// SCRAM sends (which connection, which request, in which order) with a golden
// recorded from commit 0b48ea9, before those options existed. Only the fields
// that depend on the clock are masked: the batch timestamps and the CRC over
// them (the fake broker verifies the CRC). A difference means existing
// deployments see other traffic; do not re-record the golden to make the test
// pass. SCOUTER_RECORD_PLAINTEXT_WIRE=1 is how it was recorded.
func TestPlaintextWireUnchanged(t *testing.T) {
	got := map[string][]string{}
	for _, tc := range []struct {
		name string
		acks int16
		old  bool
	}{
		{"kafka4-acks0", 0, false},
		{"kafka4-acks1", 1, false},
		{"kafka4-acksAll", -1, false},
		{"pre2.4-acks0", 0, true},
		{"pre2.4-acks1", 1, true},
	} {
		view := newView()
		view.setLeader("pulse-scouter-xlog-meta", 3, 1)
		b := &fakeBroker{t: t, node: 1, view: view, versions: defaultBrokerVersions(), conns: map[net.Conn]struct{}{}, requests: map[int16]int{}}
		if tc.old {
			b.rejectFlexibleApiVersions = true
			b.versions = map[int16]versionRange{apiProduce: {0, 7}, apiMetadata: {0, 8}, apiApiVersions: {0, 2}}
		}
		w := recordWire(t, b)
		// The values internal/server sets by default; everything else is the
		// package default.
		p := mustProducer(t, Config{Bootstrap: []string{b.addr}, ClientID: "scouter-go-pulse", Acks: tc.acks, RequestTimeout: 5 * time.Second, DeliveryTimeout: 5100 * time.Millisecond})
		enqueue(t, p, Record{Topic: "pulse-scouter-xlog-meta", Partition: 3, Key: []byte{0, 0, 0, 0, 0, 0, 0, 9},
			Value:   bytes.Repeat([]byte(`{"traceId":9,"service":"/orders"}`), 20),
			Headers: []Header{{"apm_type", []byte("SCOUTER")}, {"xlog_serializer_version", []byte("V1")}, {"xlog_application", []byte("app")}}})
		flush(t, p)
		waitRecords(t, b, 1)
		// The producer ends first and the recorder reads up to its EOF: a
		// request after the record would be kept too.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		abandoned, err := p.Close(ctx)
		cancel()
		if err != nil || abandoned != 0 {
			t.Fatalf("%s: close: %d %v", tc.name, abandoned, err)
		}
		w.waitEOF(t)
		got[tc.name] = w.frames
	}
	if os.Getenv("SCOUTER_RECORD_PLAINTEXT_WIRE") == "1" {
		raw, err := json.MarshalIndent(got, "", " ")
		if err != nil {
			t.Fatal(err)
		}
		if err = os.WriteFile(plaintextWireGolden, append(raw, '\n'), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Skip("golden recorded, nothing compared")
	}
	raw, err := os.ReadFile(plaintextWireGolden)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string][]string{}
	if err = json.Unmarshal(raw, &want); err != nil {
		t.Fatal(err)
	}
	if len(want) != len(got) {
		t.Fatalf("%d golden cases, want %d", len(want), len(got))
	}
	for name, frames := range got {
		if len(frames) != len(want[name]) {
			t.Fatalf("%s: %d frames, want %d\n%q", name, len(frames), len(want[name]), frames)
		}
		for i := range frames {
			if frames[i] != want[name][i] {
				t.Errorf("%s frame %d:\n got %s\nwant %s", name, i, frames[i], want[name][i])
			}
		}
	}
}

// wireRecorder is a listener that answers through a fakeBroker's handlers and
// keeps every request frame as "conn <n>: <hex>". Bytes that do not form a
// whole frame are kept too, so nothing sent goes unnoticed.
type wireRecorder struct {
	ln     net.Listener
	wg     sync.WaitGroup
	mu     sync.Mutex
	conns  []net.Conn
	frames []string
}

func recordWire(t *testing.T, b *fakeBroker) *wireRecorder {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	b.addr, b.portNum = ln.Addr().String(), int32(ln.Addr().(*net.TCPAddr).Port)
	b.view.brokers = append(b.view.brokers, b)
	w := &wireRecorder{ln: ln}
	w.wg.Add(1)
	go func() {
		defer w.wg.Done()
		for n := 1; ; n++ {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			w.mu.Lock()
			w.conns = append(w.conns, c)
			w.mu.Unlock()
			w.wg.Add(1)
			go func() {
				defer w.wg.Done()
				defer c.Close()
				// b.serve answers from the same bytes the recorder keeps.
				b.serve(&recordedConn{Conn: c, w: w, n: n})
			}()
		}
	}()
	t.Cleanup(w.stop)
	return w
}

// waitEOF returns when the client has closed every connection.
func (w *wireRecorder) waitEOF(t *testing.T) {
	t.Helper()
	w.ln.Close()
	ended := make(chan struct{})
	go func() {
		w.wg.Wait()
		close(ended)
	}()
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("the closed producer left a connection open")
	}
}

func (w *wireRecorder) stop() {
	w.ln.Close()
	w.mu.Lock()
	for _, c := range w.conns {
		c.Close()
	}
	w.mu.Unlock()
	w.wg.Wait()
}

type recordedConn struct {
	net.Conn
	w   *wireRecorder
	n   int
	buf []byte
}

func (c *recordedConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	c.buf = append(c.buf, p[:n]...)
	for len(c.buf) >= 4 {
		size := 4 + int(binary.BigEndian.Uint32(c.buf))
		if len(c.buf) < size {
			break
		}
		c.add(maskClock(c.buf[:size]))
		c.buf = append([]byte{}, c.buf[size:]...)
	}
	if err == io.EOF && len(c.buf) > 0 {
		c.add(c.buf)
	}
	return n, err
}

func (c *recordedConn) add(b []byte) {
	c.w.mu.Lock()
	defer c.w.mu.Unlock()
	c.w.frames = append(c.w.frames, "conn "+string(rune('0'+c.n))+": "+hex.EncodeToString(b))
}

// maskClock zeroes crc, baseTimestamp and maxTimestamp of the RecordBatch in
// a Produce request, found by its partitionLeaderEpoch -1 and magic 2.
func maskClock(frame []byte) []byte {
	out := append([]byte{}, frame...)
	if binary.BigEndian.Uint16(out[4:]) != uint16(apiProduce) {
		return out
	}
	if i := bytes.Index(out, []byte{0xff, 0xff, 0xff, 0xff, batchMagic}); i >= 12 {
		batch := out[i-12:]
		clear(batch[17:21])
		clear(batch[27:43])
	}
	return out
}
