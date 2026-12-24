package kafka

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net"
	"reflect"
	"runtime"
	"strings"
	"testing"
	"time"
)

// The timing and batching of a plain connection are not visible in
// TestPlaintextWireUnchanged, so the values behind them are pinned here.
func TestPlaintextDefaultsUnchanged(t *testing.T) {
	bootstrap := []string{"127.0.0.1:1"}
	limits, err := Limits{}.normalized()
	if err != nil {
		t.Fatal(err)
	}
	got, err := Config{Bootstrap: bootstrap}.normalized()
	if err != nil {
		t.Fatal(err)
	}
	want := Config{
		Bootstrap: bootstrap, ClientID: "scouter-go", Compression: CompressionLZ4, Limits: limits,
		BatchBytes: 128 << 10, MaxRecordBytes: 1 << 20, MaxRequestBytes: 1 << 20, BufferBytes: 64 << 20,
		MaxTopics: 64, JobQueue: 4,
		Linger: 20 * time.Millisecond, RequestTimeout: 5 * time.Second, DeliveryTimeout: 5100 * time.Millisecond,
		MetadataRefresh: 5 * time.Minute, RetryBackoff: 100 * time.Millisecond, MaxRetryBackoff: time.Second,
		DialTimeout: 5 * time.Second, IdleReconnect: 9 * time.Minute,
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("defaults changed:\n got %+v\nwant %+v", got, want)
	}
}

// A login backoff longer than DeliveryTimeout would expire every record that
// waits for it. Plain connections and the default timeouts keep their values.
func TestSecuredBackoffStaysBelowDeliveryTimeout(t *testing.T) {
	for _, tc := range []struct {
		request          time.Duration
		secured          bool
		backoff, maximum time.Duration
	}{
		{0, false, 100 * time.Millisecond, time.Second},
		{0, true, 100 * time.Millisecond, time.Second},
		{500 * time.Millisecond, false, 100 * time.Millisecond, time.Second},
		{500 * time.Millisecond, true, 100 * time.Millisecond, 300 * time.Millisecond},
		{50 * time.Millisecond, true, 75 * time.Millisecond, 75 * time.Millisecond},
	} {
		cfg := Config{Bootstrap: []string{"127.0.0.1:1"}, RequestTimeout: tc.request, TLS: tc.secured}
		cfg, err := cfg.normalized()
		if err != nil || cfg.RetryBackoff != tc.backoff || cfg.MaxRetryBackoff != tc.maximum {
			t.Errorf("%v secured=%v: %v to %v, %v", tc.request, tc.secured, cfg.RetryBackoff, cfg.MaxRetryBackoff, err)
		}
	}
}

func TestTLSVerifiesDNSName(t *testing.T) {
	ca := newTestCA(t)
	view := newView()
	b := startSecureBroker(t, view, 1, &secureBroker{tls: ca.server(t, "localhost")})
	view.setLeader("meta", 0, 1)
	_, port, err := net.SplitHostPort(b.addr)
	if err != nil {
		t.Fatal(err)
	}
	cfg, err := Config{Bootstrap: []string{b.addr}, TLS: true, RootCAs: ca.pool}.normalized()
	if err != nil {
		t.Fatal(err)
	}
	conn, err := dialBroker(context.Background(), &cfg, net.JoinHostPort("localhost", port))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.close()
	if _, err = conn.fetchMetadata([]string{"meta"}); err != nil {
		t.Fatal(err)
	}
	var name x509.HostnameError
	if _, err = dialBroker(context.Background(), &cfg, b.addr); !errors.As(err, &name) {
		t.Fatalf("IP address accepted for a DNS certificate: %v", err)
	}
}

// stuckTLS is a client TLS connection whose peer finished the handshake and
// then stopped reading (peer); a graceful close waits 5s for it.
func stuckTLS(t *testing.T, cfg *Config) (c *brokerConn, peer net.Conn) {
	t.Helper()
	ca := newTestCA(t)
	client, server := net.Pipe()
	t.Cleanup(func() { client.Close(); server.Close() })
	done := make(chan error, 1)
	go func() { done <- tls.Server(server, ca.server(t, "localhost")).Handshake() }()
	conn := tls.Client(client, &tls.Config{ServerName: "localhost", RootCAs: ca.pool, MaxVersion: tls.VersionTLS12})
	if err := conn.Handshake(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	return &brokerConn{addr: "stuck", conn: conn, raw: client, cfg: cfg, writer: newBatchWriter(cfg.Compression)}, server
}

func TestFailedTLSConnectionClosesAtOnce(t *testing.T) {
	cfg, err := Config{Bootstrap: []string{"127.0.0.1:1"}, TLS: true, RequestTimeout: 100 * time.Millisecond}.normalized()
	if err != nil {
		t.Fatal(err)
	}
	newProducer := func() (*Producer, *worker) {
		conn, _ := stuckTLS(t, &cfg)
		w := &worker{node: 1, conn: conn}
		p := &Producer{cfg: cfg, workers: map[int32]*worker{1: w}, forceCtx: context.Background()}
		p.acc.init(cfg.MaxTopics)
		return p, w
	}
	quick := func(what string, f func()) {
		t.Helper()
		started := time.Now()
		f()
		if d := time.Since(started); d > 2*time.Second {
			t.Errorf("%s took %v", what, d)
		}
	}
	p, w := newProducer()
	now := time.Now()
	if _, err := p.acc.add(Record{Topic: "t", Value: []byte("a")}, now, &cfg); err != nil {
		t.Fatal(err)
	}
	ready, _ := p.acc.collect(now, 0, true)
	quick("failed produce", func() { p.send(w, &job{addr: "stuck", batches: ready}) })
	if w.conn != nil || p.Stats().Failed != 1 {
		t.Errorf("produce did not fail: %+v", p.Stats())
	}
	p, w = newProducer()
	quick("forced shutdown", p.closeAllConns)
	if _, err := w.conn.raw.Write([]byte("a")); !errors.Is(err, io.ErrClosedPipe) {
		t.Errorf("connection still open: %v", err)
	}
}

// A worker that is saying goodbye to such a peer must not lock out the abort
// of a forced shutdown.
func TestForcedShutdownInterruptsTLSGoodbye(t *testing.T) {
	cfg, err := Config{Bootstrap: []string{"127.0.0.1:1"}, TLS: true}.normalized()
	if err != nil {
		t.Fatal(err)
	}
	conn, peer := stuckTLS(t, &cfg)
	w := &worker{node: 1, conn: conn, jobs: make(chan *job)}
	p := &Producer{cfg: cfg, workers: map[int32]*worker{1: w}}
	p.wg.Add(1)
	go p.runWorker(w)
	close(w.jobs)
	// One byte of the close_notify: the worker is now waiting for the rest.
	if _, err := io.ReadFull(peer, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	started := time.Now()
	p.closeAllConns()
	p.wg.Wait()
	if d := time.Since(started); d > 2*time.Second || w.conn != nil {
		t.Fatalf("forced shutdown took %v, connection %v", d, w.conn)
	}
}

func TestSaslResponseLengths(t *testing.T) {
	be16 := func(v int16) []byte { return binary.BigEndian.AppendUint16(nil, uint16(v)) }
	be32 := func(v int32) []byte { return binary.BigEndian.AppendUint32(nil, uint32(v)) }
	join := func(parts ...[]byte) (out []byte) {
		for _, p := range parts {
			out = append(out, p...)
		}
		return out
	}
	uvarint := func(v uint64) []byte { return binary.AppendUvarint(nil, v) }
	authenticate := func(version int16) func([]byte) error {
		return func(body []byte) error {
			token, _, err := parseSaslAuthenticateResponse(version, body, defaultLimits)
			if err != nil && token != nil {
				t.Errorf("token returned with %v", err)
			}
			return err
		}
	}
	handshake := func(body []byte) error { return parseSaslHandshakeResponse(body, defaultLimits) }
	ok, lifetime := be16(0), make([]byte, 8)
	for _, tc := range []struct {
		name  string
		parse func([]byte) error
		body  []byte
	}{
		{"handshake null list", handshake, join(ok, be32(-1))},
		{"handshake negative list", handshake, join(ok, be32(math.MinInt32))},
		{"handshake huge list", handshake, join(ok, be32(math.MaxInt32))},
		{"handshake null name", handshake, join(ok, be32(1), be16(-1))},
		{"handshake long name", handshake, join(ok, be32(1), be16(math.MaxInt16))},
		{"v0 null token", authenticate(0), join(ok, be16(-1), be32(-1))},
		{"v1 null token", authenticate(1), join(ok, be16(-1), be32(-1), lifetime)},
		{"v1 negative token", authenticate(1), join(ok, be16(-1), be32(math.MinInt32), lifetime)},
		{"v1 huge token", authenticate(1), join(ok, be16(-1), be32(math.MaxInt32), lifetime)},
		{"v1 negative message", authenticate(1), join(ok, be16(math.MinInt16), be32(0), lifetime)},
		{"v1 long message", authenticate(1), join(ok, be16(math.MaxInt16), be32(0), lifetime)},
		{"v2 huge token", authenticate(2), join(ok, uvarint(0), uvarint(math.MaxInt32), lifetime, uvarint(0))},
		{"v2 token beyond int32", authenticate(2), join(ok, uvarint(0), uvarint(math.MaxUint32), lifetime, uvarint(0))},
		{"v2 token beyond a varint", authenticate(2), join(ok, uvarint(0), uvarint(math.MaxUint64), lifetime, uvarint(0))},
		{"v2 huge message", authenticate(2), join(ok, uvarint(math.MaxInt32), uvarint(1), lifetime, uvarint(0))},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var before, after runtime.MemStats
			runtime.ReadMemStats(&before)
			err := tc.parse(tc.body)
			runtime.ReadMemStats(&after)
			if n := after.TotalAlloc - before.TotalAlloc; err == nil || n > 1<<20 {
				t.Fatalf("err %v, %d bytes allocated", err, n)
			}
		})
	}
	// A null compact token reads as empty; the SCRAM exchange refuses it.
	token, _, err := parseSaslAuthenticateResponse(2, join(ok, uvarint(0), uvarint(0), lifetime, uvarint(0)), defaultLimits)
	if err != nil || len(token) != 0 {
		t.Fatalf("v2 null token: %q %v", token, err)
	}
	c := newScramClient(*testAccount())
	c.first()
	if _, err = c.final(token); err == nil || strings.Contains(err.Error(), testPassword) {
		t.Fatalf("empty challenge: %v", err)
	}
}
