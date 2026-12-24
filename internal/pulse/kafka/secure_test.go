package kafka

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha512"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// secureBroker puts a TLS and/or SCRAM listener in front of a fakeBroker. A
// connection reaches the fakeBroker's handlers only after everything the
// listener demands, so any record or metadata request it sees was protected.
type secureBroker struct {
	*fakeBroker
	tls      *tls.Config
	account  *SCRAM
	version  int16 // highest SaslAuthenticate version offered
	lifetime time.Duration
	tamper   func(step int, reply string) string // 1 challenge, 2 server final
	silent   bool                                // accept and never answer
	refuseIn time.Duration                       // delay before a refusal

	// logins and refusals are the times of accepted connections and of
	// refusals sent; guarded by fakeBroker.mu.
	logins, refusals []time.Time

	accepted, authenticated, expired atomic.Int32
}

func startSecureBroker(t *testing.T, view *clusterView, node int32, s *secureBroker) *secureBroker {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s.fakeBroker = &fakeBroker{t: t, node: node, view: view, addr: ln.Addr().String(), portNum: int32(ln.Addr().(*net.TCPAddr).Port),
		versions: defaultBrokerVersions(), conns: map[net.Conn]struct{}{}, requests: map[int16]int{}, ln: ln}
	if s.account != nil {
		s.versions[apiSaslHandshake] = versionRange{0, 1}
		s.versions[apiSaslAuthenticate] = versionRange{0, s.version}
	}
	view.mu.Lock()
	view.brokers = append(view.brokers, s.fakeBroker)
	view.mu.Unlock()
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			s.accepted.Add(1)
			s.mu.Lock()
			if s.closed.Load() {
				s.mu.Unlock()
				c.Close()
				return
			}
			s.conns[c] = struct{}{}
			s.logins = append(s.logins, time.Now())
			s.mu.Unlock()
			s.wg.Add(1)
			go func() {
				defer s.wg.Done()
				defer c.Close()
				s.handshake(c)
			}()
		}
	}()
	t.Cleanup(s.stop)
	return s
}

func (s *secureBroker) handshake(c net.Conn) {
	if s.silent {
		io.Copy(io.Discard, c)
		return
	}
	if s.tls != nil {
		tc := tls.Server(c, s.tls)
		if tc.Handshake() != nil {
			return
		}
		c = tc
	}
	if s.account == nil {
		s.serve(c)
		return
	}
	expires, ok := s.login(c)
	if !ok {
		return
	}
	s.authenticated.Add(1)
	s.serve(&expiringConn{Conn: c, s: s, at: expires})
}

// login is the broker side of ApiVersions, SaslHandshake and SCRAM. Any other
// request before the login is a client error.
func (s *secureBroker) login(c net.Conn) (expires time.Time, ok bool) {
	var clientFirstBare, serverFirst, nonce string
	salt := []byte("0123456789abcdef")
	salted, err := pbkdf2.Key(sha512.New, s.account.Password, salt, 4096, sha512.Size)
	if err != nil {
		s.t.Error(err)
		return
	}
	for step := 0; ; {
		var head [4]byte
		if _, err := io.ReadFull(c, head[:]); err != nil {
			return
		}
		frame := make([]byte, binary.BigEndian.Uint32(head[:]))
		if _, err := io.ReadFull(c, frame); err != nil {
			return
		}
		d := &decoder{buf: frame, limits: defaultLimits}
		api, _ := d.int16()
		version, _ := d.int16()
		corr, _ := d.int32()
		d.nullableStr()
		flex := isFlexible(api, version)
		d.tagsF(flex)
		var resp []byte
		switch {
		case api == apiApiVersions && step == 0:
			if resp, err = s.handleApiVersions(version, corr, d); err != nil {
				s.t.Error(err)
				return
			}
		case api == apiSaslHandshake && version == 1 && step == 0:
			if m, err := d.str(); err != nil || m != "SCRAM-SHA-512" || d.done() != nil {
				s.t.Errorf("SaslHandshake %q %v", m, err)
				return
			}
			step = 1
			resp = s.frame(corr, false, func(e *encoder) { e.int16(0); e.int32(1); e.str("SCRAM-SHA-512") })
		case api == apiSaslAuthenticate && version == s.version && step > 0:
			var token []byte
			if flex {
				n, _, _ := d.compactLen()
				token = d.buf[d.off : d.off+n]
			} else {
				n, _ := d.int32()
				token = d.buf[d.off : d.off+int(n)]
			}
			code, reply := int16(0), ""
			if step == 1 {
				bare, found := strings.CutPrefix(string(token), "n,,n="+s.account.Username+",r=")
				if !found {
					code = 58
				}
				clientFirstBare = strings.TrimPrefix(string(token), "n,,")
				nonce = bare + "SERVER"
				serverFirst = "r=" + nonce + ",s=" + base64.StdEncoding.EncodeToString(salt) + ",i=4096"
				reply = serverFirst
			} else {
				withoutProof, proof64, _ := strings.Cut(string(token), ",p=")
				proof, _ := base64.StdEncoding.DecodeString(proof64)
				auth := clientFirstBare + "," + serverFirst + "," + withoutProof
				stored := sha512.Sum512(scramHMAC(salted, "Client Key"))
				signature := scramHMAC(stored[:], auth)
				if len(proof) != len(signature) || withoutProof != "c=biws,r="+nonce {
					code = 58
				} else {
					for i := range proof {
						proof[i] ^= signature[i]
					}
					if sha512.Sum512(proof) != stored {
						code = 58
					}
				}
				reply = "v=" + base64.StdEncoding.EncodeToString(scramHMAC(scramHMAC(salted, "Server Key"), auth))
			}
			if s.tamper != nil {
				reply = s.tamper(step, reply)
			}
			resp = s.frame(corr, flex, func(e *encoder) {
				e.int16(code)
				if code != 0 {
					e.strF(flex, "Authentication failed")
					reply = ""
				} else {
					e.nullStrF(flex)
				}
				if flex {
					e.compactBytes([]byte(reply))
				} else {
					e.nullableBytes([]byte(reply))
				}
				if version >= 1 {
					e.int64(s.lifetime.Milliseconds())
				}
				e.tagsF(flex)
			})
			step++
			if code != 0 {
				time.Sleep(s.refuseIn)
				s.mu.Lock()
				s.refusals = append(s.refusals, time.Now())
				s.mu.Unlock()
				c.Write(resp)
				return
			}
		default:
			s.t.Errorf("broker %d: api %d v%d before the login (step %d)", s.node, api, version, step)
			return
		}
		if step == 3 && s.lifetime > 0 {
			expires = time.Now().Add(s.lifetime)
		}
		if _, err := c.Write(resp); err != nil {
			return
		}
		if step == 3 {
			return expires, true
		}
	}
}

// expiringConn drops the connection at the first bytes after the session
// lifetime, like a broker with connections.max.reauth.ms.
type expiringConn struct {
	net.Conn
	s  *secureBroker
	at time.Time
}

func (c *expiringConn) Read(p []byte) (int, error) {
	n, err := c.Conn.Read(p)
	if n > 0 && !c.at.IsZero() && time.Now().After(c.at) {
		c.s.expired.Add(1)
		return 0, io.EOF
	}
	return n, err
}

// testCA issues server certificates for the given names or addresses.
type testCA struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pool *x509.CertPool
}

func newTestCA(t *testing.T) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "test CA"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	pool := x509.NewCertPool()
	pool.AddCert(cert)
	return &testCA{cert, key, pool}
}

func (ca *testCA) server(t *testing.T, host string) *tls.Config {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: host}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour),
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}}
	if ip := net.ParseIP(host); ip != nil {
		tmpl.IPAddresses = []net.IP{ip}
	} else {
		tmpl.DNSNames = []string{host}
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, key.Public(), ca.key)
	if err != nil {
		t.Fatal(err)
	}
	return &tls.Config{Certificates: []tls.Certificate{{Certificate: [][]byte{der}, PrivateKey: key}}}
}

const testPassword = "correct horse 비밀"

func testAccount() *SCRAM { return &SCRAM{Username: "sender", Password: testPassword} }

func secureConfig(view *clusterView, log *errorLog) Config {
	cfg := testConfig(view, log)
	cfg.DeliveryTimeout = 400 * time.Millisecond
	return cfg
}

func TestScramAndTLSOnEveryBrokerConnection(t *testing.T) {
	ca := newTestCA(t)
	for _, tc := range []struct {
		name    string
		tls     bool
		scram   bool
		version int16
		acks    int16
	}{
		{"scram-v0", false, true, 0, 1},
		{"scram-v1", false, true, 1, 0},
		{"scram-v2", false, true, 2, 1},
		{"tls", true, false, 0, 1},
		{"tls+scram", true, true, 2, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			view := newView()
			var log errorLog
			a, b := &secureBroker{version: tc.version}, &secureBroker{version: tc.version}
			for i, s := range []*secureBroker{a, b} {
				if tc.tls {
					s.tls = ca.server(t, "127.0.0.1")
				}
				if tc.scram {
					s.account = testAccount()
				}
				startSecureBroker(t, view, int32(i+1), s)
			}
			view.setLeader("meta", 0, 1)
			view.setLeader("meta", 1, 2)
			cfg := testConfig(view, &log)
			cfg.Bootstrap = []string{a.addr} // b is known from metadata only
			cfg.Acks = tc.acks
			if tc.tls {
				cfg.TLS, cfg.RootCAs = true, ca.pool
			}
			if tc.scram {
				cfg.SCRAM = testAccount()
			}
			p := mustProducer(t, cfg)
			send := func() {
				enqueue(t, p, Record{Topic: "meta", Partition: 0, Value: []byte("a")})
				enqueue(t, p, Record{Topic: "meta", Partition: 1, Value: []byte("b")})
				flush(t, p)
			}
			send()
			waitRecords(t, a.fakeBroker, 1)
			waitRecords(t, b.fakeBroker, 1)
			if len(log.events) != 0 {
				t.Fatalf("errors %+v", log.events)
			}
			// Restart: the first request on the dead connection may be lost
			// (Java retries=0), the redial must log in again.
			b.closeConns()
			before := b.accepted.Load()
			waitUntil(t, 5*time.Second, "delivery after reconnect", func() bool {
				send()
				time.Sleep(20 * time.Millisecond)
				return len(b.records()) >= 2
			})
			if b.accepted.Load() == before {
				t.Fatal("no reconnect")
			}
			if tc.scram && b.authenticated.Load() != b.accepted.Load() {
				t.Fatalf("%d of %d connections authenticated", b.authenticated.Load(), b.accepted.Load())
			}
		})
	}
}

// refused runs a producer against brokers that must not receive anything and
// returns the reported errors.
func refused(t *testing.T, cfg Config, log *errorLog, brokers ...*secureBroker) {
	t.Helper()
	p := mustProducer(t, cfg)
	started := time.Now()
	enqueue(t, p, Record{Topic: "meta", Partition: 0, Value: []byte("a")})
	if d := time.Since(started); d > 100*time.Millisecond {
		t.Fatalf("Enqueue waited %v", d)
	}
	flush(t, p)
	if s := p.Stats(); s.Failed != 1 || s.SentRecords != 0 || s.MetadataFailures == 0 {
		t.Fatalf("stats %+v", s)
	}
	for _, b := range brokers {
		if n := b.requestCount(apiMetadata) + b.requestCount(apiProduce); n != 0 {
			t.Fatalf("broker received %d requests", n)
		}
	}
	log.mu.Lock()
	defer log.mu.Unlock()
	for _, ev := range log.events {
		if strings.Contains(fmt.Sprintf("%+v %v", ev, ev.Err), testPassword) {
			t.Fatalf("password in %v", ev.Err)
		}
	}
}

func TestScramRefusals(t *testing.T) {
	flip := func(s string) string { // another valid base64 signature
		c := byte('A')
		if s[2] == 'A' {
			c = 'B'
		}
		return s[:2] + string(c) + s[3:]
	}
	for _, tc := range []struct {
		name, want string
		password   string
		tamper     func(int, string) string
	}{
		{"wrong password", "SASL_AUTHENTICATION_FAILED", "wrong", nil},
		{"forged server signature", "wrong SCRAM server signature", testPassword, func(step int, r string) string {
			if step == 2 {
				return flip(r)
			}
			return r
		}},
		{"missing server signature", "no SCRAM server signature", testPassword, func(step int, r string) string {
			if step == 2 {
				return ""
			}
			return r
		}},
		{"replaced nonce", "nonce", testPassword, func(step int, r string) string {
			if step == 1 {
				return "r=other" + r[2:]
			}
			return r
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			view := newView()
			b := startSecureBroker(t, view, 1, &secureBroker{account: testAccount(), version: 2, tamper: tc.tamper})
			view.setLeader("meta", 0, 1)
			var log errorLog
			cfg := secureConfig(view, &log)
			cfg.RetryBackoff, cfg.MaxRetryBackoff = 50*time.Millisecond, 100*time.Millisecond
			cfg.SCRAM = &SCRAM{Username: "sender", Password: tc.password}
			refused(t, cfg, &log, b)
			if ev, ok := log.find(func(ev ErrorEvent) bool {
				return ev.Operation == "metadata.dial" && errors.Is(ev.Err, ErrAuthentication) && strings.Contains(ev.Err.Error(), tc.want)
			}); !ok {
				t.Fatalf("no %q in %+v (%+v)", tc.want, log.events, ev)
			}
			// 400ms of delivery timeout with 50, 100, 100... ms between logins.
			if n := b.accepted.Load(); n < 2 || n > 8 {
				t.Fatalf("%d logins", n)
			}
		})
	}
}

func TestScramNeedsBrokerSupport(t *testing.T) {
	view := newView()
	b := startSecureBroker(t, view, 1, &secureBroker{}) // plain broker without the SASL apis
	view.setLeader("meta", 0, 1)
	var log errorLog
	cfg := secureConfig(view, &log)
	cfg.SCRAM = testAccount()
	refused(t, cfg, &log, b)
	if !log.has(ErrUnsupportedVersion) {
		t.Fatalf("errors %+v", log.events)
	}
}

func TestTLSRefusals(t *testing.T) {
	ca, other := newTestCA(t), newTestCA(t)
	old := ca.server(t, "127.0.0.1")
	old.MinVersion, old.MaxVersion = tls.VersionTLS10, tls.VersionTLS11
	expect := func(check func(error) bool) func(*testing.T, *errorLog) {
		return func(t *testing.T, log *errorLog) {
			if _, ok := log.find(func(ev ErrorEvent) bool { return check(ev.Err) }); !ok {
				t.Fatalf("errors %+v", log.events)
			}
		}
	}
	for _, tc := range []struct {
		name   string
		server *tls.Config
		roots  *x509.CertPool
		check  func(*testing.T, *errorLog)
	}{
		{"other CA", ca.server(t, "127.0.0.1"), other.pool, expect(func(err error) bool {
			var e x509.UnknownAuthorityError
			return errors.As(err, &e)
		})},
		{"system trust store", ca.server(t, "127.0.0.1"), nil, expect(func(err error) bool {
			var e *tls.CertificateVerificationError
			return errors.As(err, &e)
		})},
		{"host name mismatch", ca.server(t, "kafka.example"), ca.pool, expect(func(err error) bool {
			var e x509.HostnameError
			return errors.As(err, &e)
		})},
		{"TLS 1.1 broker", old, ca.pool, expect(func(err error) bool { return strings.Contains(err.Error(), "protocol version") })},
	} {
		t.Run(tc.name, func(t *testing.T) {
			view := newView()
			b := startSecureBroker(t, view, 1, &secureBroker{tls: tc.server})
			view.setLeader("meta", 0, 1)
			var log errorLog
			cfg := secureConfig(view, &log)
			cfg.TLS, cfg.RootCAs = true, tc.roots
			refused(t, cfg, &log, b)
			if n := b.requestCount(apiApiVersions); n != 0 {
				t.Fatalf("%d requests after a refused handshake", n)
			}
			tc.check(t, &log)
		})
	}
}

// A broker whose login fails while metadata from another broker works must not
// be dialled once per batch.
func TestRefusedLeaderIsRedialledWithBackoff(t *testing.T) {
	view := newView()
	a := startSecureBroker(t, view, 1, &secureBroker{account: testAccount(), version: 2})
	b := startSecureBroker(t, view, 2, &secureBroker{account: &SCRAM{Username: "sender", Password: "changed"}, version: 2})
	view.setLeader("meta", 0, 1)
	view.setLeader("meta", 1, 2)
	var log errorLog
	cfg := secureConfig(view, &log)
	cfg.Bootstrap = []string{a.addr}
	cfg.Linger = time.Millisecond
	cfg.RetryBackoff, cfg.MaxRetryBackoff = 100*time.Millisecond, 200*time.Millisecond
	cfg.SCRAM = testAccount()
	p := mustProducer(t, cfg)
	const n = 100
	for range n {
		enqueue(t, p, Record{Topic: "meta", Partition: 0, Value: []byte("a")})
		enqueue(t, p, Record{Topic: "meta", Partition: 1, Value: []byte("b")})
		time.Sleep(10 * time.Millisecond)
	}
	flush(t, p)
	waitRecords(t, a.fakeBroker, n) // the healthy broker is unaffected
	if s := p.Stats(); s.Failed != n || s.SentRecords != n || s.Pending != 0 {
		t.Fatalf("stats %+v", s)
	}
	if got := b.accepted.Load(); got < 3 || got > 20 {
		t.Fatalf("%d logins for %d batches", got, n)
	}
}

func TestSessionLifetimeRenewsBeforeExpiry(t *testing.T) {
	view := newView()
	b := startSecureBroker(t, view, 1, &secureBroker{account: testAccount(), version: 1, lifetime: time.Second})
	view.setLeader("meta", 0, 1)
	var log errorLog
	cfg := testConfig(view, &log)
	cfg.SCRAM = testAccount()
	p := mustProducer(t, cfg) // acks=0: a request after the expiry would be lost silently
	n := 0
	for end := time.Now().Add(2500 * time.Millisecond); time.Now().Before(end); n++ {
		enqueue(t, p, Record{Topic: "meta", Partition: 0, Value: []byte("a")})
		time.Sleep(10 * time.Millisecond)
	}
	flush(t, p)
	waitRecords(t, b.fakeBroker, n)
	if s := p.Stats(); s.Reconnects < 3 || s.Failed != 0 || b.expired.Load() != 0 || len(log.events) != 0 {
		t.Fatalf("stats %+v expired %d errors %+v", s, b.expired.Load(), log.events)
	}
}

func TestCloseAbortsSecuredSetup(t *testing.T) {
	for _, useTLS := range []bool{false, true} {
		view := newView()
		b := startSecureBroker(t, view, 1, &secureBroker{silent: true})
		cfg := testConfig(view, nil)
		cfg.DialTimeout, cfg.RequestTimeout = 30*time.Second, 30*time.Second
		cfg.TLS, cfg.SCRAM = useTLS, testAccount()
		p := mustProducer(t, cfg)
		enqueue(t, p, Record{Topic: "meta", Partition: 0, Value: []byte("a")})
		waitUntil(t, 5*time.Second, "dial", func() bool { return b.accepted.Load() > 0 })
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		started := time.Now()
		abandoned, _ := p.Close(ctx)
		cancel()
		if d := time.Since(started); d > 2*time.Second || abandoned != 1 {
			t.Fatalf("tls=%v: Close took %v, abandoned %d", useTLS, d, abandoned)
		}
	}
}

func TestSecurityConfigValidation(t *testing.T) {
	base := Config{Bootstrap: []string{"127.0.0.1:1"}}
	for name, change := range map[string]func(*Config){
		"no password":       func(c *Config) { c.SCRAM = &SCRAM{Username: "u"} },
		"no user":           func(c *Config) { c.SCRAM = &SCRAM{Password: "p"} },
		"roots without TLS": func(c *Config) { c.RootCAs = x509.NewCertPool() },
	} {
		cfg := base
		change(&cfg)
		if _, err := NewProducer(cfg); !errors.Is(err, ErrInvalidConfig) {
			t.Errorf("%s: %v", name, err)
		}
	}
}

// loginPacing runs body against a plain and a SCRAM broker. A login is
// expensive for both sides, so only secured connections slow down; a plain
// producer must keep the cadence it had before the options existed.
func loginPacing(t *testing.T, body func(t *testing.T, secured bool, view *clusterView, b *secureBroker, cfg Config)) {
	for _, secured := range []bool{false, true} {
		t.Run(fmt.Sprintf("secured=%v", secured), func(t *testing.T) {
			view := newView()
			b := &secureBroker{version: 2}
			if secured {
				b.account = testAccount()
			}
			startSecureBroker(t, view, 1, b)
			view.setLeader("meta", 0, 1)
			cfg := testConfig(view, nil)
			cfg.Linger = time.Millisecond
			cfg.RetryBackoff, cfg.MaxRetryBackoff = 20*time.Millisecond, 200*time.Millisecond
			if secured {
				cfg.SCRAM = testAccount()
			}
			body(t, secured, view, b, cfg)
		})
	}
}

// A broker answers an unauthorized acks=0 produce by closing the connection,
// so every login succeeds and every connection breaks right after it.
func TestConnectionClosedAfterLoginIsRedialledWithBackoff(t *testing.T) {
	loginPacing(t, func(t *testing.T, secured bool, _ *clusterView, b *secureBroker, cfg Config) {
		b.mu.Lock()
		b.produceError = func(string, int32, int32) int16 { // called with b.mu held
			for c := range b.conns {
				c.Close()
			}
			return 29
		}
		b.mu.Unlock()
		p := mustProducer(t, cfg)
		for end := time.Now().Add(2 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
			enqueue(t, p, Record{Topic: "meta", Partition: 0, Value: []byte("a")})
		}
		dials, accepted := p.Stats().Reconnects, b.accepted.Load()
		t.Logf("%d produce dials, %d connections in 2s", dials, accepted)
		// 2s at 200ms plus the first steps; metadata follows each failure.
		if secured && (dials < 3 || dials > 20 || accepted > 45) {
			t.Fatalf("%d produce dials, %d connections", dials, accepted)
		}
		if !secured && dials < 40 {
			t.Fatalf("a plain producer slowed down: %d dials", dials)
		}
	})
}

// A topic (missing, or not authorized) or a single partition (the topic has
// fewer than configured) without a leader keeps the metadata stale: its
// refreshes slow down, the other records are not affected.
func TestMissingLeaderSlowsMetadataRefresh(t *testing.T) {
	for name, missing := range map[string]Record{
		"topic":     {Topic: "denied", Partition: 0, Value: []byte("b")},
		"partition": {Topic: "meta", Partition: 1, Value: []byte("b")},
	} {
		t.Run(name, func(t *testing.T) {
			loginPacing(t, func(t *testing.T, secured bool, view *clusterView, b *secureBroker, cfg Config) {
				cfg.DeliveryTimeout = 300 * time.Millisecond
				p := mustProducer(t, cfg)
				n := 0
				for end := time.Now().Add(2 * time.Second); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
					enqueue(t, p, Record{Topic: "meta", Partition: 0, Value: []byte("a")})
					enqueue(t, p, missing)
					n++
				}
				refreshes := p.Stats().MetadataRefreshes
				t.Logf("%d refreshes in 2s", refreshes)
				if secured && (refreshes < 3 || refreshes > 20) || !secured && refreshes < 40 {
					t.Fatalf("%d refreshes", refreshes)
				}
				flush(t, p)
				waitRecords(t, b.fakeBroker, n)
				if s := p.Stats(); s.MetadataFailures != 0 || s.SentRecords != uint64(n) || s.Failed != uint64(n) || s.Reconnects != 1 {
					t.Fatalf("stats %+v, %d records each", s, n)
				}
				view.setLeader(missing.Topic, missing.Partition, 1)
				waitUntil(t, 5*time.Second, "delivery once there is a leader", func() bool {
					enqueue(t, p, missing)
					time.Sleep(10 * time.Millisecond)
					return len(b.records()) > n
				})
			})
		})
	}
}

// The pause between two logins counts from the end of the refused one. A
// broker that takes longer than the backoff to refuse (Kafka delays the answer
// on purpose) must not be asked again without a pause.
func TestSlowRefusalIsStillFollowedByAPause(t *testing.T) {
	view := newView()
	b := startSecureBroker(t, view, 1, &secureBroker{account: testAccount(), version: 2, refuseIn: 300 * time.Millisecond})
	view.setLeader("meta", 0, 1)
	cfg := testConfig(view, nil)
	cfg.RetryBackoff, cfg.MaxRetryBackoff = 200*time.Millisecond, 200*time.Millisecond
	cfg.SCRAM = &SCRAM{Username: "sender", Password: "wrong"}
	p := mustProducer(t, cfg)
	for end := time.Now().Add(2500 * time.Millisecond); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
		enqueue(t, p, Record{Topic: "meta", Partition: 0, Value: []byte("a")})
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if len(b.logins) < 3 {
		t.Fatalf("%d logins", len(b.logins))
	}
	for i := 1; i < len(b.logins); i++ {
		if pause := b.logins[i].Sub(b.refusals[i-1]); pause < 150*time.Millisecond {
			t.Errorf("login %d of %d started %v after the previous refusal", i+1, len(b.logins), pause)
		}
	}
}

// A connection that worked for longer than the backoff and then broke (broker
// restart) is replaced at once.
func TestEstablishedConnectionIsRedialledAtOnce(t *testing.T) {
	loginPacing(t, func(t *testing.T, _ bool, _ *clusterView, b *secureBroker, cfg Config) {
		cfg.RetryBackoff, cfg.MaxRetryBackoff = time.Second, time.Second
		p := mustProducer(t, cfg)
		send := func() { enqueue(t, p, Record{Topic: "meta", Partition: 0, Value: []byte("a")}) }
		send()
		waitRecords(t, b.fakeBroker, 1)
		time.Sleep(1100 * time.Millisecond)
		b.closeConns()
		started := time.Now()
		waitUntil(t, 5*time.Second, "delivery after the reconnect", func() bool {
			send()
			time.Sleep(5 * time.Millisecond)
			return len(b.records()) > 1
		})
		if d := time.Since(started); d > 700*time.Millisecond {
			t.Fatalf("reconnected after %v", d)
		}
	})
}
