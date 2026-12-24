package kafka

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"time"
)

// brokerConn is one TCP connection to one broker with the api versions it
// negotiated. Requests are issued one at a time (no pipelining), so the
// correlation id of the next response is always known. The owner (a worker or
// the metadata fetch) serializes use; closeConn may be called concurrently to
// abort blocked I/O.
type brokerConn struct {
	addr               string
	conn               net.Conn
	raw                net.Conn // the TCP connection under conn (the same without TLS)
	cfg                *Config
	correlation        int32
	versions           map[int16]versionRange
	apiVersionsVersion int16
	produceVersion     int16
	metadataVersion    int16
	lastUse            time.Time
	renewAt            time.Time // zero: the broker set no session lifetime
	writer             *batchWriter
}

// dialBroker connects, exchanges ApiVersions and negotiates Produce and
// Metadata versions. Both must be available or the connection is rejected.
//
// ApiVersions is first sent as v3 (flexible, with client software name and
// version). A broker that does not know v3 answers UNSUPPORTED_VERSION in the
// v0 layout; the request is then repeated as v0 on the same connection, like
// the Java NetworkClient does.
//
// With Config.TLS the handshake comes first, within DialTimeout. With
// Config.SCRAM the SASL exchange follows the version negotiation. A failure of
// either fails the dial: nothing is ever retried without them.
func dialBroker(ctx context.Context, cfg *Config, addr string) (*brokerConn, error) {
	if !cfg.secured() {
		return openBroker(ctx, cfg, addr)
	}
	// The extra round trips share one bound, so a slow or silent broker holds
	// the coordinator and Close no longer than on a plain connection.
	setup, cancel := context.WithTimeout(ctx, cfg.DialTimeout+cfg.RequestTimeout)
	defer cancel()
	c, err := openBroker(setup, cfg, addr)
	if ended := setup.Err(); ended != nil {
		// Also after a success: the connection may already have been closed.
		c.abort()
		if err == nil {
			err = ended
		}
		return nil, fmt.Errorf("connection setup did not finish: %w", err)
	}
	return c, err
}

func openBroker(ctx context.Context, cfg *Config, addr string) (*brokerConn, error) {
	dialCtx, cancel := context.WithTimeout(ctx, cfg.DialTimeout)
	defer cancel()
	raw, err := (&net.Dialer{}).DialContext(dialCtx, "tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", addr, err)
	}
	if tcp, ok := raw.(*net.TCPConn); ok {
		_ = tcp.SetNoDelay(true)
	}
	c := &brokerConn{addr: addr, conn: raw, raw: raw, cfg: cfg}
	if cfg.secured() {
		stop := context.AfterFunc(ctx, func() { raw.Close() })
		defer stop()
	}
	if cfg.TLS {
		if c.conn, err = startTLS(dialCtx, cfg, raw, addr); err != nil {
			raw.Close()
			return nil, fmt.Errorf("tls %s: %w", addr, err)
		}
	}
	for _, v := range []int16{supportedVersions[apiApiVersions].max, 0} {
		c.apiVersionsVersion = v
		var body []byte
		body, err = c.exchange(apiApiVersions, v, func(e *encoder) { encodeApiVersionsRequest(e, v) }, true)
		if err == nil {
			c.versions, err = parseApiVersionsResponse(v, body, cfg.Limits)
		}
		var kerr Error
		if v != 0 && errors.As(err, &kerr) && kerr.Code == errUnsupportedVersionCode {
			continue
		}
		break
	}
	if err != nil {
		raw.Close()
		return nil, fmt.Errorf("api versions %s: %w", addr, err)
	}
	if c.produceVersion, err = negotiate(c.versions, apiProduce); err != nil {
		raw.Close()
		return nil, fmt.Errorf("%s: %w", addr, err)
	}
	if c.metadataVersion, err = negotiate(c.versions, apiMetadata); err != nil {
		raw.Close()
		return nil, fmt.Errorf("%s: %w", addr, err)
	}
	if cfg.SCRAM != nil {
		if err = c.authenticate(); err != nil {
			raw.Close()
			return nil, fmt.Errorf("sasl %s: %w", addr, err)
		}
	}
	c.writer = newBatchWriter(cfg.Compression)
	return c, nil
}

func startTLS(ctx context.Context, cfg *Config, raw net.Conn, addr string) (net.Conn, error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	conn := tls.Client(raw, &tls.Config{ServerName: host, RootCAs: cfg.RootCAs, MinVersion: tls.VersionTLS12})
	return conn, conn.HandshakeContext(ctx)
}

// authenticate runs SaslHandshake and the two SaslAuthenticate rounds of
// SCRAM-SHA-512 on a connection that has negotiated its versions.
func (c *brokerConn) authenticate() error {
	handshake, err := negotiate(c.versions, apiSaslHandshake)
	if err != nil {
		return err
	}
	version, err := negotiate(c.versions, apiSaslAuthenticate)
	if err != nil {
		return err
	}
	body, err := c.exchange(apiSaslHandshake, handshake, func(e *encoder) { encodeSaslHandshakeRequest(e, scramMechanism) }, true)
	if err != nil {
		return err
	}
	if err = parseSaslHandshakeResponse(body, c.cfg.Limits); err != nil {
		return fmt.Errorf("%w: %s: %w", ErrAuthentication, scramMechanism, err)
	}
	send := func(token []byte) ([]byte, time.Duration, error) {
		body, err := c.exchange(apiSaslAuthenticate, version, func(e *encoder) { encodeSaslAuthenticateRequest(e, version, token) }, true)
		if err != nil {
			return nil, 0, err
		}
		reply, lifetime, err := parseSaslAuthenticateResponse(version, body, c.cfg.Limits)
		if err != nil {
			return nil, 0, fmt.Errorf("%w: %w", ErrAuthentication, err)
		}
		return reply, lifetime, nil
	}
	scram := newScramClient(*c.cfg.SCRAM)
	challenge, _, err := send(scram.first())
	if err != nil {
		return err
	}
	final, err := scram.final(challenge)
	if err != nil {
		return err
	}
	started := time.Now()
	outcome, lifetime, err := send(final)
	if err != nil {
		return err
	}
	if err = scram.verify(outcome); err != nil {
		return err
	}
	if lifetime > 0 {
		// The broker drops the connection at the first request after the
		// lifetime (KIP-368). Like the Java client, renew at 85% of it.
		c.renewAt = started.Add(lifetime / 20 * 17)
	}
	return nil
}

// sessionEnding reports that the broker is about to stop accepting requests
// on this connection, so the next one needs a new connection.
func (c *brokerConn) sessionEnding(now time.Time) bool {
	return !c.renewAt.IsZero() && !now.Before(c.renewAt)
}

func (c *brokerConn) close() {
	if c != nil && c.conn != nil {
		c.conn.Close()
	}
}

// abort closes a failed connection, or one that must not hold up Close. It
// skips the TLS close_notify, which waits up to 5s for a peer that stopped
// reading.
func (c *brokerConn) abort() {
	if c != nil && c.raw != nil {
		c.raw.Close()
	}
}

// exchange writes one request and, when wantResponse, reads exactly one
// response frame and returns its body after the response header (correlation
// id, plus the tagged field section of header v1). Both directions share one
// RequestTimeout deadline. Any error leaves the connection unusable; the
// caller must close it.
func (c *brokerConn) exchange(key, version int16, body func(*encoder), wantResponse bool) ([]byte, error) {
	c.correlation++
	corr := c.correlation
	e := &encoder{buf: make([]byte, 0, 256)}
	e.int32(0)
	encodeRequestHeader(e, key, version, corr, c.cfg.ClientID)
	body(e)
	binary.BigEndian.PutUint32(e.buf, uint32(len(e.buf)-4))
	deadline := time.Now().Add(c.cfg.RequestTimeout)
	if err := c.conn.SetDeadline(deadline); err != nil {
		return nil, err
	}
	if _, err := c.conn.Write(e.buf); err != nil {
		return nil, fmt.Errorf("write: %w", err)
	}
	if !wantResponse {
		return nil, nil
	}
	var head [4]byte
	if _, err := io.ReadFull(c.conn, head[:]); err != nil {
		return nil, fmt.Errorf("read: %w", err)
	}
	size := int32(binary.BigEndian.Uint32(head[:]))
	if size < 4 {
		return nil, fmt.Errorf("%w: response size %d", ErrMalformed, size)
	}
	if int(size) > c.cfg.Limits.MaxResponseBytes {
		return nil, fmt.Errorf("%w: response size %d > %d", ErrLimit, size, c.cfg.Limits.MaxResponseBytes)
	}
	frame := make([]byte, size)
	if _, err := io.ReadFull(c.conn, frame); err != nil {
		return nil, fmt.Errorf("read: %w", err)
	}
	if got := int32(binary.BigEndian.Uint32(frame)); got != corr {
		return nil, fmt.Errorf("%w: correlation id %d, want %d", ErrMalformed, got, corr)
	}
	if !responseHeaderFlexible(key, version) {
		return frame[4:], nil
	}
	d := &decoder{buf: frame, off: 4, limits: c.cfg.Limits}
	if err := d.skipTags(); err != nil {
		return nil, fmt.Errorf("response header: %w", err)
	}
	return frame[d.off:], nil
}

// fetchMetadata asks this broker for the given topics.
func (c *brokerConn) fetchMetadata(topics []string) (*metadataResponse, error) {
	v := c.metadataVersion
	body, err := c.exchange(apiMetadata, v, func(e *encoder) { encodeMetadataRequest(e, v, topics) }, true)
	if err != nil {
		return nil, err
	}
	return parseMetadataResponse(v, body, c.cfg.Limits)
}

// produce sends batches (unique topic/partitions) and returns per-partition
// results when acks != 0. With acks=0 the broker sends nothing back.
func (c *brokerConn) produce(batches []*batch) ([]partitionResult, error) {
	v := c.produceVersion
	acks := c.cfg.Acks
	timeout := int32(c.cfg.RequestTimeout / time.Millisecond)
	body, err := c.exchange(apiProduce, v, func(e *encoder) { encodeProduceRequest(e, v, acks, timeout, batches, c.writer) }, acks != 0)
	if err != nil {
		return nil, err
	}
	if acks == 0 {
		return nil, nil
	}
	return parseProduceResponse(v, body, c.cfg.Limits)
}
