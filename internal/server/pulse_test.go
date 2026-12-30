package server

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"io"
	"log"
	"net"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/snowvil/scouter-go/internal/config"
	"github.com/snowvil/scouter-go/internal/protocol"
	"github.com/snowvil/scouter-go/internal/pulse"
	"github.com/snowvil/scouter-go/internal/pulse/kafka"
)

type memorySink struct {
	mu      sync.Mutex
	records []pulse.Record
}

func (m *memorySink) Enqueue(_ context.Context, rec pulse.Record) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.records = append(m.records, rec)
	return nil
}

// The runtime wires the ingest hooks to the Pulse dispatcher and the sink,
// reads the Java keys from the properties file and reports stats at shutdown.
func TestRuntimePulseStream(t *testing.T) {
	sink := &memorySink{}
	original := newPulseSink
	newPulseSink = func(cfg pulse.Config, opts *PulseConfig, _ func(kafka.ErrorEvent)) (pulse.Sink, *kafka.Producer, error) {
		if cfg.KafkaServers != "127.0.0.1:1" || cfg.TopicPartitionCount != 7 || opts.Acks != 1 {
			t.Errorf("config not applied: %+v acks=%d", cfg, opts.Acks)
		}
		return sink, nil, nil
	}
	defer func() { newPulseSink = original }()
	values, unknown, err := ReadPulseProperties(strings.NewReader("# scouter.conf\next_plugin_pulse_kafka_servers=127.0.0.1:1\nplugin_pulse_kafka_topic_partition_count : 7\next_plugin_pulse_typo=1\nnet_tcp_client_port=6100\n"))
	if err != nil || len(unknown) != 1 || unknown[0] != "ext_plugin_pulse_typo" || len(values) != 2 {
		t.Fatal(values, unknown, err)
	}
	var logs bytes.Buffer
	log.SetOutput(&logs)
	defer log.SetOutput(os.Stderr)
	root := t.TempDir()
	cfg := Config{Directory: root, Location: time.UTC, UDP: "127.0.0.1:0", TCP: "127.0.0.1:0", Username: "admin", Password: "admin", CounterXML: []byte("<Counters/>"), Pulse: &PulseConfig{Values: values, Acks: 1}}
	r, err := Open(cfg)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	now := time.Now().UnixMilli()
	date := now - now%86400000 + 3600000
	const obj, svc = int32(4242), int32(777)
	for _, p := range []protocol.Pack{
		&protocol.TextPack{XType: "object", Hash: obj, Text: "host/instance/pulse-app@node-1"},
		&protocol.TextPack{XType: "service", Hash: svc, Text: "GET /pulse/<id>"},
		&protocol.XLogPack{EndTime: date, ObjHash: obj, Service: svc, TxID: -99, Elapsed: 12},
		&protocol.ProfilePack{Time: date, ObjHash: obj, Service: svc, TxID: -99, Profile: []byte{}},
	} {
		if err = r.engine.Accept(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	deadline := time.Now().Add(5 * time.Second)
	for {
		sink.mu.Lock()
		n := len(sink.records)
		sink.mu.Unlock()
		if n >= 1 || time.Now().After(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	cancel()
	if err = <-done; err != nil {
		t.Fatal(err)
	}
	sink.mu.Lock()
	defer sink.mu.Unlock()
	if len(sink.records) != 1 {
		t.Fatalf("records %d; log:\n%s", len(sink.records), logs.String())
	}
	rec := sink.records[0]
	var key [8]byte
	txid := int64(-99)
	binary.BigEndian.PutUint64(key[:], uint64(txid))
	if rec.Topic != pulse.DefaultXLogMetaTopic || rec.Partition != pulse.Partition("pulse-app", 7) || !bytes.Equal(rec.Key, key[:]) || len(rec.Headers) != 3 || string(rec.Headers[2].Value) != "pulse-app" {
		t.Fatalf("%+v", rec)
	}
	if !bytes.Contains(rec.Value, []byte(`"transactionDictContent":"GET /pulse/<id>"`)) || !bytes.HasSuffix(bytes.TrimSpace(rec.Value), []byte(`"xtype":0}`)) {
		t.Fatalf("%s", rec.Value)
	}
	out := logs.String()
	if !strings.Contains(out, "pulse enabled") || !strings.Contains(out, "pulse={XLog:{Enqueued:1 Dropped:0 Sent:1") {
		t.Fatalf("stats line missing:\n%s", out)
	}
	for _, key := range []string{pulse.KeyExcludeApplications, pulse.KeyRebaseTransactionApps, pulse.KeyNonSpringBasedApplications} {
		if !strings.Contains(out, "WARNING: pulse: "+key+" is not set") {
			t.Fatalf("missing-key warning for %s absent:\n%s", key, out)
		}
	}
	if _, err = os.Stat(filepath.Join(root, "lock.dat")); !os.IsNotExist(err) {
		t.Fatal("lock not released", err)
	}
}

// An XLog processed before its service TextPack is not sent and never retried
// (as in the original), but it is counted apart from the extension exclusion
// in /health and the shutdown report. The next XLog of the service is sent.
func TestRuntimePulseCountsXLogAheadOfServiceText(t *testing.T) {
	sink := &memorySink{}
	original := newPulseSink
	newPulseSink = func(pulse.Config, *PulseConfig, func(kafka.ErrorEvent)) (pulse.Sink, *kafka.Producer, error) {
		return sink, nil, nil
	}
	defer func() { newPulseSink = original }()
	var logs bytes.Buffer
	log.SetOutput(&logs)
	defer log.SetOutput(os.Stderr)
	r, err := Open(Config{Directory: t.TempDir(), Location: time.UTC, UDP: "127.0.0.1:0", TCP: "127.0.0.1:0", Username: "admin", Password: "admin", CounterXML: []byte("<Counters/>"),
		Pulse: &PulseConfig{Values: map[string]string{pulse.KeyKafkaServers: "127.0.0.1:1", pulse.KeyDebug: "true"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	const obj, svc = int32(4242), int32(-777)
	accept := func(p protocol.Pack) {
		t.Helper()
		if err := r.engine.Accept(context.Background(), p); err != nil {
			t.Fatal(err)
		}
	}
	xlog := func(txid int64) *protocol.XLogPack {
		return &protocol.XLogPack{EndTime: time.Now().UnixMilli(), ObjHash: obj, Service: svc, TxID: txid, Elapsed: 12}
	}
	stats := func() pulse.QueueStats { return r.pulse.dispatcher.Stats().XLog }
	waitStats := func(done func(pulse.QueueStats) bool) {
		t.Helper()
		for deadline := time.Now().Add(5 * time.Second); !done(stats()); time.Sleep(time.Millisecond) {
			if time.Now().After(deadline) {
				t.Fatalf("stats %+v", stats())
			}
		}
	}
	accept(&protocol.TextPack{XType: "object", Hash: obj, Text: "host/instance/pulse-app@node-1"})
	accept(xlog(1))
	// The last thing counted for a missing service text, after its event.
	waitStats(func(s pulse.QueueStats) bool { return s.ServiceTextMissing == 1 })
	accept(&protocol.TextPack{XType: "service", Hash: svc, Text: "GET /pulse/<id>"})
	accept(xlog(2))
	waitStats(func(s pulse.QueueStats) bool { return s.Sent+s.Filtered == 2 })

	sink.mu.Lock()
	records := append([]pulse.Record(nil), sink.records...)
	sink.mu.Unlock()
	if len(records) != 1 || binary.BigEndian.Uint64(records[0].Key) != 2 {
		t.Fatalf("records %+v", records)
	}
	rec := httptest.NewRecorder()
	r.healthHandler(rec, httptest.NewRequest("GET", "/health", nil))
	var health struct {
		Pulse struct {
			Dispatcher struct {
				XLog map[string]any
			} `json:"dispatcher"`
		} `json:"pulse"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &health); err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]float64{"Sent": 1, "Filtered": 1, "ServiceTextMissing": 1, "TextMissing": 0} {
		if got, ok := health.Pulse.Dispatcher.XLog[key].(float64); !ok || got != want {
			t.Errorf("/health %s = %v, want %v", key, health.Pulse.Dispatcher.XLog[key], want)
		}
	}
	r.pulse.logEvent()
	if out := logs.String(); !strings.Contains(out, `pulse xlog-meta transaction-extension txid=1: "service text missing hash=-777"`) {
		t.Errorf("filter log:\n%s", out)
	}
	if err := r.Close(); err != nil {
		t.Fatal(err)
	}
	if r.pulseReport == nil {
		t.Fatal("no shutdown report")
	}
	if !strings.Contains(*r.pulseReport, "ServiceTextMissing:1 TextMissing:0") {
		t.Errorf("shutdown report %s", *r.pulseReport)
	}
}

// ext_plugin_pulse_enable=false keeps the stream off even with a config file.
func TestRuntimePulseDisabledByKey(t *testing.T) {
	root := t.TempDir()
	r, err := Open(Config{Directory: root, Location: time.UTC, UDP: "127.0.0.1:0", TCP: "127.0.0.1:0", Username: "admin", Password: "admin", CounterXML: []byte("<Counters/>"), Pulse: &PulseConfig{Values: map[string]string{pulse.KeyEnable: "false", pulse.KeyKafkaServers: "127.0.0.1:1"}}})
	if err != nil {
		t.Fatal(err)
	}
	if r.pulse != nil {
		t.Fatal("stream created while disabled")
	}
	r.Close()
}

// A bad Pulse configuration is isolated like the Java plugin: collection
// starts, the error is logged and visible in /health, the stream stays off.
func TestRuntimePulseConfigErrorIsIsolated(t *testing.T) {
	root := t.TempDir()
	r, err := Open(Config{Directory: root, Location: time.UTC, UDP: "127.0.0.1:0", TCP: "127.0.0.1:0", Username: "admin", Password: "admin", CounterXML: []byte("<Counters/>"), Pulse: &PulseConfig{Values: map[string]string{pulse.KeyKafkaTopicPartitionCount: "-5", pulse.KeyKafkaServers: "127.0.0.1:1"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.pulse != nil || r.pulseError == "" {
		t.Fatal(r.pulse, r.pulseError)
	}
}

func TestPulseAppFilterWarnings(t *testing.T) {
	values, _, err := ReadPulseProperties(strings.NewReader("ext_plugin_pulse_exclude_applications=\next_plugin_pulse_rebase_transaction_applications=app-a|/|3\n"))
	if err != nil {
		t.Fatal(err)
	}
	// "key=" is a deliberate empty value and a set key is fine; only the
	// missing non-Spring key is reported.
	got := pulseAppFilterWarnings(values, true)
	if len(got) != 1 || !strings.HasPrefix(got[0], "WARNING: pulse: "+pulse.KeyNonSpringBasedApplications+" is not set: the Spring URI filter applies to every application") {
		t.Fatal(got)
	}
	if got := pulseAppFilterWarnings(nil, true); len(got) != 3 {
		t.Fatal(got)
	}
	// With the Spring URI filter off the non-Spring list has no effect.
	if got := pulseAppFilterWarnings(values, false); len(got) != 0 {
		t.Fatal(got)
	}
	if got := pulseAppFilterWarnings(nil, false); len(got) != 2 {
		t.Fatal(got)
	}
	values[pulse.KeyNonSpringBasedApplications] = "app-a"
	if got := pulseAppFilterWarnings(values, true); len(got) != 0 {
		t.Fatal(got)
	}
}

func TestPulseRebaseEntryWarnings(t *testing.T) {
	const (
		form      = " is ignored: it is not application|delimiter|number"
		number    = " is ignored: its last part is not a number"
		name      = " is ignored: its application name is blank"
		delimiter = " is ignored: its delimiter is blank"
	)
	for _, c := range []struct {
		value string
		want  []string
	}{
		{"", nil},
		{" , ,", nil},
		{"app-a|/|3", nil},
		{"app-a|/|3,, App-B|-|2 ,", nil},
		{"|/|3", []string{"1" + name}},
		{"app-a|/|3,, \u00a0|/|3,app-b,|/|2", []string{"3" + name, "4" + form, "5" + name}},
		{"a|/,a|/|2|z,||", []string{"1" + form, "2" + form, "3" + form}},
		{"a|/|n", []string{"1" + number}},
		{"app-a| |2,app-b||2,app-c|\u00a0|1", []string{"1" + delimiter, "2" + delimiter, "3" + delimiter}},
	} {
		conf, err := pulse.ParseJavaConfig(map[string]string{pulse.KeyRebaseTransactionApps: c.value})
		if err != nil {
			t.Fatal(err)
		}
		got := pulseRebaseEntryWarnings(conf.SkippedRebaseEntries)
		if len(got) != len(c.want) {
			t.Errorf("%q: %q", c.value, got)
			continue
		}
		for i, want := range c.want {
			if want = "WARNING: pulse: " + pulse.KeyRebaseTransactionApps + " entry " + want; got[i] != want {
				t.Errorf("%q: %q want %q", c.value, got[i], want)
			}
		}
	}
	conf, err := pulse.ParseJavaConfig(nil)
	if err != nil || len(pulseRebaseEntryWarnings(conf.SkippedRebaseEntries)) != 0 {
		t.Fatal(conf.SkippedRebaseEntries, err)
	}
}

// A "\" left at the end of the rebase setting joins the next line of
// scouter.conf to its last entry. The runtime warns of that entry once, when it
// opens, without its text: the line can hold a password.
func TestRuntimePulseRebaseWarningHidesSetting(t *testing.T) {
	const secret = "synthetic-secret"
	for _, c := range []struct{ name, rebase, password, want string }{
		{"own entry", "app-a|/|3,", secret, "entry 2 is ignored: it is not application|delimiter|number"},
		{"joined to the number", "app-a|/|3", secret, "entry 1 is ignored: its last part is not a number"},
		{"password with separators", "app-a|/|3,", secret + "| |2", "entry 2 is ignored: its delimiter is blank"},
		{"password with a comma", "app-a|/|3,", "x," + secret, "entry 3 is ignored: it is not application|delimiter|number"},
	} {
		t.Run(c.name, func(t *testing.T) {
			var logs bytes.Buffer
			log.SetOutput(&logs)
			defer log.SetOutput(os.Stderr)
			path := filepath.Join(t.TempDir(), "scouter.conf")
			text := pulse.KeyKafkaServers + "=127.0.0.1:1\n" + pulse.KeyRebaseTransactionApps + "=" + c.rebase + "\\\nsynthetic_password=" + c.password + "\n"
			if err := os.WriteFile(path, []byte(text), 0600); err != nil {
				t.Fatal(err)
			}
			store, err := config.Open(path, config.Options{RestartKeys: pulse.JavaKeys()})
			if err != nil {
				t.Fatal(err)
			}
			values := store.Current().Values(pulse.JavaKeys())
			if !strings.Contains(values[pulse.KeyRebaseTransactionApps], secret) {
				t.Fatalf("the next line was not joined: %q", values)
			}
			r, err := Open(Config{Directory: t.TempDir(), Location: time.UTC, UDP: "127.0.0.1:0", TCP: "127.0.0.1:0", Username: "admin", Password: "admin", CounterXML: []byte("<Counters/>"), Pulse: &PulseConfig{Values: values}})
			if err != nil {
				t.Fatal(err)
			}
			if err := r.Close(); err != nil {
				t.Fatal(err)
			}
			out := logs.String()
			if strings.Count(out, "WARNING: pulse: "+pulse.KeyRebaseTransactionApps+" "+c.want+"\n") != 1 {
				t.Errorf("no warning %q:\n%s", c.want, out)
			}
			if strings.Contains(out, secret) || strings.Contains(out, "synthetic_password") {
				t.Errorf("the setting reached the log:\n%s", out)
			}
		})
	}
}

// java.util.Properties semantics: a bare key line is an empty value.
func TestReadPulsePropertiesBareKey(t *testing.T) {
	values, unknown, err := ReadPulseProperties(strings.NewReader("ext_plugin_pulse_enable\n"))
	if err != nil || len(unknown) != 0 || values[pulse.KeyEnable] != "" {
		t.Fatal(values, unknown, err)
	}
	if _, ok := values[pulse.KeyEnable]; !ok {
		t.Fatal("bare key dropped")
	}
	conf, err := pulse.ParseJavaConfig(values)
	if err != nil || conf.Enable {
		t.Fatal("bare ext_plugin_pulse_enable must disable like Java parseBoolean(\"\")", conf.Enable, err)
	}
}

type fakeTextEngine struct{ byDate map[string]string }

func (f fakeTextEngine) Text(_ context.Context, date, _ string, _ int32) (string, bool, error) {
	v, ok := f.byDate[date]
	return v, ok, nil
}

// TextCache approximation: an event-date miss falls back to the receive date.
func TestPulseLookupFallsBackToToday(t *testing.T) {
	today := storageDate(time.Now().UnixMilli(), time.UTC)
	lookup := pulseLookup(fakeTextEngine{map[string]string{today: "host/i/app@n"}}, time.UTC)
	if v, ok, err := lookup(context.Background(), "20200101", "object", 1); err != nil || !ok || v != "host/i/app@n" {
		t.Fatal(v, ok, err)
	}
	lookup = pulseLookup(fakeTextEngine{map[string]string{}}, time.UTC)
	if _, ok, err := lookup(context.Background(), "20200101", "object", 1); err != nil || ok {
		t.Fatal(ok, err)
	}
}

// /health reports the Kafka producer counters next to the dispatcher's.
func TestHealthPulseKafkaStats(t *testing.T) {
	root := t.TempDir()
	r, err := Open(Config{Directory: root, Location: time.UTC, UDP: "127.0.0.1:0", TCP: "127.0.0.1:0", Username: "admin", Password: "admin", CounterXML: []byte("<Counters/>"), Pulse: &PulseConfig{Values: map[string]string{pulse.KeyKafkaServers: "127.0.0.1:1"}}})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()
	if r.pulse == nil || r.pulse.producer == nil {
		t.Fatal("pulse producer not opened", r.pulseError)
	}
	rec := httptest.NewRecorder()
	r.healthHandler(rec, httptest.NewRequest("GET", "/health", nil))
	var health struct {
		Pulse map[string]json.RawMessage `json:"pulse"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &health); err != nil || health.Pulse["kafka"] == nil || health.Pulse["dispatcher"] == nil {
		t.Fatalf("pulse health %s %v", rec.Body.String(), err)
	}
}

// blockingSink holds every record until release is closed.
type blockingSink struct{ release chan struct{} }

func (b *blockingSink) Enqueue(ctx context.Context, _ pulse.Record) error {
	select {
	case <-b.release:
	case <-ctx.Done():
	}
	return nil
}

// A queue-drop event that finds the runtime's event queue full is counted as
// dropped and not charged to the dispatcher's rate limit: the next drop is
// delivered at once instead of 10s later.
func TestPulseDropEventRetriedWhenEventQueueFull(t *testing.T) {
	sink := &blockingSink{release: make(chan struct{})}
	original := newPulseSink
	newPulseSink = func(pulse.Config, *PulseConfig, func(kafka.ErrorEvent)) (pulse.Sink, *kafka.Producer, error) {
		return sink, nil, nil
	}
	defer func() { newPulseSink = original }()
	root := t.TempDir()
	r, err := Open(Config{Directory: root, Location: time.UTC, UDP: "127.0.0.1:0", TCP: "127.0.0.1:0", Username: "admin", Password: "admin", CounterXML: []byte("<Counters/>"),
		Pulse: &PulseConfig{Values: map[string]string{pulse.KeyKafkaServers: "127.0.0.1:1", pulse.KeyKafkaDispatchQueueCapacity: "1", pulse.KeyKafkaDispatchWorkerCount: "1"}}})
	if err != nil {
		t.Fatal(err)
	}
	released := false
	defer func() {
		if !released {
			close(sink.release)
		}
		r.Close()
	}()
	ctx := context.Background()
	now := time.Now().UnixMilli()
	const obj, svc = int32(4242), int32(777)
	for _, p := range []protocol.Pack{
		&protocol.TextPack{XType: "object", Hash: obj, Text: "host/instance/pulse-app@node-1"},
		&protocol.TextPack{XType: "service", Hash: svc, Text: "GET /pulse/<id>"},
	} {
		if err := r.engine.Accept(ctx, p); err != nil {
			t.Fatal(err)
		}
	}
	s := r.pulse
	for len(s.events) < cap(s.events) {
		s.events <- pulse.Event{Queue: "test", Kind: "filler"}
	}
	offer := func() bool {
		return s.dispatcher.OfferXLog(&protocol.XLogPack{EndTime: now, ObjHash: obj, Service: svc, TxID: -99, Elapsed: 12})
	}
	deadline := time.Now().Add(5 * time.Second)
	for offer() {
		if time.Now().After(deadline) {
			t.Fatal("the dispatch queue never filled")
		}
		time.Sleep(time.Millisecond)
	}
	if s.dropped.Load() == 0 {
		t.Fatal("drop event into a full event queue not counted")
	}
	for len(s.events) > 0 {
		<-s.events
	}
	if offer() {
		t.Fatal("offer accepted while the sink is blocked")
	}
	select {
	case e := <-s.events:
		if e.Kind != "dropped" {
			t.Fatalf("event %+v", e)
		}
	default:
		t.Fatal("the next drop event was suppressed by the rate limit")
	}
	close(sink.release)
	released = true
}

// securityProbe accepts Kafka connections, with or without TLS, and reports
// how each one starts: "plain" or "tls", then "open" when the client asks for
// metadata without a login, or the user name line of its SCRAM login.
func securityProbe(t *testing.T, cert *tls.Config) (string, <-chan string) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	seen := make(chan string, 16)
	serve := func(raw net.Conn) {
		defer raw.Close()
		in := bufio.NewReader(raw)
		first, err := in.Peek(1)
		if err != nil {
			return
		}
		var conn io.ReadWriter = struct {
			io.Reader
			io.Writer
		}{in, raw}
		how := "plain "
		if first[0] == 0x16 { // TLS handshake record
			how = "tls "
			conn = tls.Server(peekedConn{raw, in}, cert)
		}
		for {
			var size uint32
			if binary.Read(conn, binary.BigEndian, &size) != nil || size < 8 || size > 1<<16 {
				return
			}
			req := make([]byte, size)
			if _, err := io.ReadFull(conn, req); err != nil {
				return
			}
			var body []byte
			switch api, version := binary.BigEndian.Uint16(req), binary.BigEndian.Uint16(req[2:]); api {
			case 18: // ApiVersions: only v0 is known
				code := uint16(0)
				if version > 0 {
					code = 35
				}
				body = binary.BigEndian.AppendUint16(nil, code)
				ranges := []uint16{0, 3, 12, 3, 0, 13, 17, 0, 1, 18, 0, 0, 36, 0, 0}
				body = binary.BigEndian.AppendUint32(body, uint32(len(ranges)/3))
				for _, v := range ranges {
					body = binary.BigEndian.AppendUint16(body, v)
				}
			case 17: // SaslHandshake
				const mechanism = "SCRAM-SHA-512"
				body = []byte{0, 0, 0, 0, 0, 1, 0, byte(len(mechanism))}
				body = append(body, mechanism...)
			case 36: // SaslAuthenticate: n,,n=<user>,r=<nonce>
				if _, login, ok := bytes.Cut(req, []byte("n,,")); ok {
					user, _, _ := bytes.Cut(login, []byte(",r="))
					seen <- how + string(user)
				}
				return
			default:
				seen <- how + "open"
				return
			}
			out := binary.BigEndian.AppendUint32(nil, uint32(4+len(body)))
			out = append(append(out, req[4:8]...), body...)
			if _, err := conn.Write(out); err != nil {
				return
			}
		}
	}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go serve(c)
		}
	}()
	return ln.Addr().String(), seen
}

type peekedConn struct {
	net.Conn
	r io.Reader
}

func (c peekedConn) Read(p []byte) (int, error) { return c.r.Read(p) }

// The Kafka security settings reach the connections of the producer: losing
// them on the way would send records and logins over a plain connection.
func TestPulseSecurityReachesProducer(t *testing.T) {
	web := httptest.NewTLSServer(nil) // only for its certificate for 127.0.0.1
	defer web.Close()
	roots := x509.NewCertPool()
	roots.AddCert(web.Certificate())
	account := &kafka.SCRAM{Username: "pulse-user", Password: "not-a-real-password"}
	for _, tc := range []struct {
		security *PulseSecurity
		want     string
	}{
		{nil, "plain open"},
		{&PulseSecurity{TLS: true, RootCAs: roots}, "tls open"},
		{&PulseSecurity{SCRAM: account}, "plain n=pulse-user"},
		{&PulseSecurity{TLS: true, RootCAs: roots, SCRAM: account}, "tls n=pulse-user"},
	} {
		addr, seen := securityProbe(t, &tls.Config{Certificates: web.TLS.Certificates})
		conf, err := pulse.ParseJavaConfig(map[string]string{pulse.KeyKafkaServers: addr})
		if err != nil {
			t.Fatal(err)
		}
		sink, producer, err := newPulseSink(conf, &PulseConfig{Security: tc.security}, nil)
		if err != nil {
			t.Fatal(err)
		}
		if err = sink.Enqueue(context.Background(), pulse.Record{Topic: "t", Value: []byte("v")}); err != nil {
			t.Fatal(err)
		}
		select {
		case got := <-seen:
			if got != tc.want {
				t.Errorf("connection starts %q, want %q", got, tc.want)
			}
		case <-time.After(20 * time.Second):
			t.Errorf("no usable connection, want %q", tc.want)
		}
		ended, cancel := context.WithCancel(context.Background())
		cancel()
		producer.Close(ended)
	}
}

// The record limit reaches the producer with and without Kafka security; not
// set, it is the plugin's 1 MiB.
func TestPulseRecordLimitReachesProducer(t *testing.T) {
	conf, err := pulse.ParseJavaConfig(map[string]string{pulse.KeyKafkaServers: "127.0.0.1:1"})
	if err != nil {
		t.Fatal(err)
	}
	for _, security := range []*PulseSecurity{nil, {TLS: true}} {
		for limit, fits := range map[int]bool{0: false, 2 << 20: true} {
			sink, producer, err := newPulseSink(conf, &PulseConfig{MaxRecordBytes: limit, Security: security}, nil)
			if err != nil {
				t.Fatal(err)
			}
			err = sink.Enqueue(context.Background(), pulse.Record{Topic: "t", Value: make([]byte, 3<<19)})
			if fits && err != nil || !fits && !errors.Is(err, kafka.ErrRecordTooLarge) {
				t.Errorf("limit %d, security %t: %v", limit, security != nil, err)
			}
			ended, cancel := context.WithCancel(context.Background())
			cancel()
			producer.Close(ended)
		}
	}
	if _, _, err = newPulseSink(conf, &PulseConfig{MaxRecordBytes: kafka.MaxRecordLimit + 1}, nil); !errors.Is(err, kafka.ErrInvalidConfig) {
		t.Errorf("above the range: %v", err)
	}
}
