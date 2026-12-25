package kafka

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"math/rand"
	"slices"
	"strings"
	"testing"
	"time"
)

// recordOfSize returns a record whose batch, holding only it, has exactly
// batchBytes bytes before compression.
func recordOfSize(t testing.TB, partition int32, batchBytes int) Record {
	t.Helper()
	rec := Record{Topic: "t", Partition: partition, Key: make([]byte, 8), Headers: []Header{{Key: "apm_type", Value: []byte("SCOUTER")}}}
	size := func(n int) int {
		rec.Value = make([]byte, n)
		return batchHeaderLen + len(encodeRecord(nil, rec, 0, 0))
	}
	n := batchBytes
	for range 4 {
		n -= size(n) - batchBytes
	}
	if got := size(n); got != batchBytes {
		t.Fatalf("no record of %d bytes (got %d)", batchBytes, got)
	}
	rand.New(rand.NewSource(int64(batchBytes))).Read(rec.Value) // incompressible: the wire is as large as the batch
	return rec
}

func TestMaxRecordBytesRange(t *testing.T) {
	for _, tc := range []struct {
		n  int
		ok bool
	}{
		{MinRecordLimit - 1, false}, {MinRecordLimit, true}, {DefaultRecordLimit, true}, {DefaultRecordLimit + 1, true},
		{MaxRecordLimit, true}, {MaxRecordLimit + 1, false}, {-1, false}, {0, false},
	} {
		err := CheckRecordLimit(tc.n)
		if (err == nil) != tc.ok || err != nil && !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%d: %v", tc.n, err)
		}
		if tc.n == 0 {
			continue // Config: zero is the default
		}
		if _, err = (Config{Bootstrap: []string{"x"}, MaxRecordBytes: tc.n}).normalized(); (err == nil) != tc.ok {
			t.Errorf("config %d: %v", tc.n, err)
		}
	}
	cfg, err := Config{Bootstrap: []string{"x"}}.normalized()
	if err != nil {
		t.Fatal(err)
	}
	// What the range rests on: no batch of ordinary records exceeds the lowest
	// value, and one record of the highest leaves most of the buffer free.
	if cfg.MaxRecordBytes != DefaultRecordLimit || cfg.BatchBytes > MinRecordLimit || int64(MaxRecordLimit)*4 > cfg.BufferBytes {
		t.Errorf("range does not match the defaults: %+v", cfg)
	}
}

// The limit is inclusive, counts the whole uncompressed batch, and a record
// above it is dropped and counted, never cut. The same on every connection.
func TestMaxRecordBytesBoundary(t *testing.T) {
	ca := newTestCA(t)
	for _, tc := range []struct {
		name       string
		max, limit int
		secured    bool
		acks       int16
	}{
		{"default", 0, 1 << 20, false, 0},
		{"default secured", 0, 1 << 20, true, 1},
		{"raised", 3 << 20, 3 << 20, false, 0},
		{"raised secured", 3 << 20, 3 << 20, true, 1},
		{"highest", MaxRecordLimit, MaxRecordLimit, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			view := newView()
			view.setLeader("t", 0, 1)
			var log errorLog
			var b *fakeBroker
			if tc.secured {
				b = startSecureBroker(t, view, 1, &secureBroker{version: 2, tls: ca.server(t, "127.0.0.1"), account: testAccount()}).fakeBroker
			} else {
				b = startFakeBroker(t, view, 1)
			}
			cfg := testConfig(view, &log)
			cfg.Acks, cfg.MaxRecordBytes = tc.acks, tc.max
			if tc.secured {
				cfg.TLS, cfg.RootCAs, cfg.SCRAM = true, ca.pool, testAccount()
			}
			p := mustProducer(t, cfg)
			if err := p.Enqueue(context.Background(), recordOfSize(t, 0, tc.limit+1)); !errors.Is(err, ErrRecordTooLarge) {
				t.Fatalf("one byte over: %v", err)
			}
			rec := recordOfSize(t, 0, tc.limit)
			enqueue(t, p, rec)
			flush(t, p)
			waitRecords(t, b, 1)
			if !bytes.Equal(b.records()[0].value, rec.Value) {
				t.Fatal("the record did not arrive whole")
			}
			s := p.Stats()
			if s.Enqueued != 1 || s.SentRecords != 1 || s.SentBatches != 1 || s.Dropped != 1 || s.DroppedBufferFull != 0 || s.Failed != 0 || s.PendingBytes != 0 || len(log.events) != 0 {
				t.Fatalf("stats %+v errors %+v", s, log.events)
			}
		})
	}
}

// jobSizes lists the jobs a dispatch round queued as batch sizes.
func jobSizes(w *worker) [][]int {
	var out [][]int
	for len(w.jobs) > 0 {
		var sizes []int
		for _, b := range (<-w.jobs).batches {
			sizes = append(sizes, b.encodedSize())
		}
		out = append(out, sizes)
	}
	return out
}

// Raising the limit must not change how ordinary batches share requests: up
// to 1 MiB per request, with or without a large record between them. The
// large record travels in a request of its own.
func TestLargeRecordTravelsAlone(t *testing.T) {
	const small, large = 100 << 10, 3 << 20
	for _, secured := range []bool{false, true} {
		run := func(max, largeAt int) [][]int {
			d := newDispatchBench(t, secured)
			cfg := d.cfg
			cfg.MaxRecordBytes = max
			cfg, err := cfg.normalized()
			if err != nil {
				t.Fatal(err)
			}
			d.cfg = cfg
			for i := range 25 {
				size := small
				if i == largeAt {
					size = large
				}
				if _, err := d.acc.add(recordOfSize(t, int32(i), size), d.now, &d.cfg); err != nil {
					t.Fatal(err)
				}
				d.acc.requeue(first(d.acc.collect(d.now, 0, true))) // seal, newest first
			}
			d.dispatch(d.now, true)
			return jobSizes(d.w)
		}
		want := run(0, -1)
		if len(want) != 3 || len(want[0]) != 10 {
			t.Fatalf("secured=%t: default grouping %v", secured, want)
		}
		if got := run(MaxRecordLimit, -1); !slices.EqualFunc(got, want, slices.Equal) {
			t.Errorf("secured=%t: ordinary batches are grouped %v with a raised limit, %v by default", secured, got, want)
		}
		alone := 0
		for _, sizes := range run(large, 12) {
			if slices.Contains(sizes, large) {
				alone++
				if len(sizes) != 1 {
					t.Errorf("secured=%t: large record shares a request: %v", secured, sizes)
				}
			} else if len(sizes) > 10 {
				t.Errorf("secured=%t: request %v", secured, sizes)
			}
		}
		if alone != 1 {
			t.Errorf("secured=%t: %d requests with the large record", secured, alone)
		}
	}
}

// A record that follows a large one on its partition must not take a free place
// in an earlier request. Without a large record a plain connection keeps the
// grouping it always had.
func TestLargeRecordKeepsPartitionOrder(t *testing.T) {
	for _, secured := range []bool{false, true} {
		d := newDispatchBench(t, secured)
		d.cfg.MaxRecordBytes = 3 << 20
		add := func(partition int32, n uint32, size int) {
			t.Helper()
			rec := recordOfSize(t, partition, size)
			binary.BigEndian.PutUint32(rec.Value[len(rec.Value)-4:], n)
			// recordNumber reads the end of the value when there are no headers.
			rec.Headers = nil
			if _, err := d.acc.add(rec, d.now, &d.cfg); err != nil {
				t.Fatal(err)
			}
			sealed, _ := d.acc.collect(d.now, 0, true)
			d.acc.requeue(sealed)
		}
		add(1, 0, 1000)
		add(0, 0, 3<<20) // leaves room next to partition 1
		add(0, 1, 1000)
		add(0, 2, 2<<20)
		add(0, 3, 1000)
		add(1, 1, 1000)
		got := map[int32][]uint32{}
		d.dispatch(d.now, true)
		for d.take(d.w, got) > 0 {
			d.dispatch(d.now, true)
		}
		if !slices.Equal(got[0], []uint32{0, 1, 2, 3}) || !slices.Equal(got[1], []uint32{0, 1}) {
			t.Errorf("secured=%t: order %v", secured, got)
		}
	}
}

// With acks=0 a refusal is invisible: the record counts as sent, nothing is
// reported, and the broker only closes the connection. Later records arrive
// again once the producer has noticed.
func TestRefusedLargeRecordIsSilentWithoutAcks(t *testing.T) {
	view := newView()
	view.setLeader("t", 0, 1)
	b := startFakeBroker(t, view, 1)
	b.produceSize = func(_ int32, size int) int16 {
		if size > 1<<20 {
			return 10 // MESSAGE_TOO_LARGE
		}
		return 0
	}
	var log errorLog
	cfg := testConfig(view, &log)
	cfg.MaxRecordBytes = 3 << 20
	p := mustProducer(t, cfg)
	small := Record{Topic: "t", Value: []byte("small")}
	enqueue(t, p, small)
	flush(t, p)
	waitRecords(t, b, 1)
	enqueue(t, p, recordOfSize(t, 0, 2<<20))
	flush(t, p)
	if s := p.Stats(); s.SentRecords != 2 || s.Failed != 0 || s.Dropped != 0 || len(log.events) != 0 {
		t.Fatalf("stats %+v errors %+v", s, log.events)
	}
	waitUntil(t, 5*time.Second, "delivery after the refusal", func() bool {
		enqueue(t, p, small)
		flush(t, p)
		return len(b.records()) > 1
	})
	for _, r := range b.records() {
		if string(r.value) != "small" {
			t.Fatal("the refused record was stored")
		}
	}
	if s := p.Stats(); s.Reconnects != 2 {
		t.Fatalf("stats %+v", s)
	}
}

// Records before and after a large one on the same partition never share its
// batch, so a refusal (acks=1) fails the large record and nothing else.
func TestRefusedLargeRecordFailsAlone(t *testing.T) {
	view := newView()
	view.setLeader("t", 0, 1)
	view.setLeader("t", 1, 1)
	b := startFakeBroker(t, view, 1)
	const messageTooLarge = 10
	largeCorr := make(map[int32]bool)
	b.produceSize = func(corr int32, size int) int16 {
		if size > 1<<20 {
			largeCorr[corr] = true
			return messageTooLarge
		}
		if largeCorr[corr] {
			t.Error("an ordinary batch shares the request of a large record")
		}
		return 0
	}
	var log errorLog
	cfg := testConfig(view, &log)
	cfg.Acks, cfg.MaxRecordBytes = 1, 3<<20
	p := mustProducer(t, cfg)
	small := func(n uint32) {
		for partition := range int32(2) {
			enqueue(t, p, Record{Topic: "t", Partition: partition, Value: binary.BigEndian.AppendUint32(nil, n)})
		}
	}
	small(0)
	enqueue(t, p, recordOfSize(t, 0, 2<<20))
	small(1)
	flush(t, p)
	waitRecords(t, b, 4)
	s := p.Stats()
	if s.Enqueued != 5 || s.SentRecords != 4 || s.Failed != 1 || s.Dropped != 0 {
		t.Fatalf("stats %+v", s)
	}
	if _, ok := log.find(func(e ErrorEvent) bool { return strings.Contains(e.Err.Error(), "MESSAGE_TOO_LARGE") }); !ok {
		t.Fatalf("errors %+v", log.events)
	}
}

// A large record is held to BufferBytes like any other.
func TestLargeRecordsStayWithinBuffer(t *testing.T) {
	d := newDispatchBench(t, false)
	d.cfg.MaxRecordBytes = MaxRecordLimit
	n := 0
	for ; n < 20; n++ {
		if _, err := d.acc.add(recordOfSize(t, int32(n), MaxRecordLimit), time.Now(), &d.cfg); err != nil {
			if !errors.Is(err, ErrBufferFull) {
				t.Fatal(err)
			}
			break
		}
	}
	if _, held := d.acc.pending(); n != 16 || held != 64<<20 {
		t.Fatalf("%d records, %d bytes held", n, held)
	}
}
