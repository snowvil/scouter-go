package kafka

import (
	"context"
	"crypto/x509"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"
)

// TestRealBrokerSecureProduce sends records over TLS and/or SCRAM-SHA-512 to
// the isolated broker of scripts/kafka-security.py, which compares what an
// independent Java consumer reads with the JSON lines written here. It is
// skipped without SCOUTER_KAFKA_SECURE_BOOTSTRAP, and a skip is not a pass.
func TestRealBrokerSecureProduce(t *testing.T) {
	bootstrap := os.Getenv("SCOUTER_KAFKA_SECURE_BOOTSTRAP")
	if bootstrap == "" {
		t.Skip("real broker not configured (scripts/kafka-security.py)")
	}
	acks, err := strconv.Atoi(os.Getenv("SCOUTER_KAFKA_ACKS"))
	if err != nil {
		t.Fatal(err)
	}
	topic := os.Getenv("SCOUTER_KAFKA_TOPIC")
	var log errorLog
	cfg := Config{Bootstrap: []string{bootstrap}, Acks: int16(acks), OnError: log.handler}
	if path := os.Getenv("SCOUTER_KAFKA_SECURE_CA"); path != "" {
		pem, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		cfg.TLS, cfg.RootCAs = true, x509.NewCertPool()
		if !cfg.RootCAs.AppendCertsFromPEM(pem) {
			t.Fatal("no CA certificate")
		}
	}
	if user := os.Getenv("SCOUTER_KAFKA_SECURE_USER"); user != "" {
		cfg.SCRAM = &SCRAM{Username: user, Password: os.Getenv("SCOUTER_KAFKA_SECURE_PASSWORD")}
	}
	f, err := os.Create(os.Getenv("SCOUTER_KAFKA_EXPECT_OUT"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	out := json.NewEncoder(f)
	p := mustProducer(t, cfg)
	const n = 300
	for i := range n {
		rec := Record{Topic: topic, Partition: int32(i % 3), Key: binary.BigEndian.AppendUint64(nil, uint64(-i)),
			Value:   []byte(fmt.Sprintf(`{"seq":%d,"text":"한글 \"quote\" \\"}`, i)),
			Headers: []Header{{Key: "apm_type", Value: []byte("SCOUTER")}, {Key: "xlog_serializer_version", Value: []byte("V1")}}}
		enqueue(t, p, rec)
		headers := []map[string]string{}
		for _, h := range rec.Headers {
			headers = append(headers, map[string]string{"key": h.Key, "value_hex": hex.EncodeToString(h.Value)})
		}
		if err = out.Encode(map[string]any{"partition": rec.Partition, "key_hex": hex.EncodeToString(rec.Key), "value_hex": hex.EncodeToString(rec.Value), "headers": headers}); err != nil {
			t.Fatal(err)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()
	if abandoned, err := p.Close(ctx); err != nil || abandoned != 0 {
		t.Fatal(abandoned, err)
	}
	if s := p.Stats(); s.SentRecords != n || s.Failed != 0 || len(log.events) != 0 {
		t.Fatalf("stats %+v errors %+v", s, log.events)
	}
}
