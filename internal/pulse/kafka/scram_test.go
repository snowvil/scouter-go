package kafka

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
)

// The exchange below was produced by kafka-clients 4.0.0
// (org.apache.kafka.common.security.scram.internals.ScramFormatter and
// ScramMessages) and recomputed with Python hashlib/hmac; both agree. The
// name needs RFC 5802 escaping and the password is not ASCII.
const (
	vectorNonce       = "rOprNGfwEbeRWgbNEkqO"
	vectorClientFirst = "n,,n=scouter=2Ca=3Db,r=rOprNGfwEbeRWgbNEkqO"
	vectorServerFirst = "r=rOprNGfwEbeRWgbNEkqOserverPART+/9,s=MDEyMzQ1Njc4OWFiY2RlZg==,i=8192"
	vectorClientFinal = "c=biws,r=rOprNGfwEbeRWgbNEkqOserverPART+/9,p=m3MbaofFriv9s6XsUdAykLwIVv72fE3VxnssE11khV83B9b/Ca5Nh4RenkYz0DnhTnV0FBYkkhOUXnip7ByP2Q=="
	vectorServerFinal = "v=NVxo801c+vsVa2guRjnE6hpH8in7lNlCBDP4dC1YWsIjq0RmFdV2wf56D8wbRAtuSV5TlO2iTnFOFrjI6Ngd6Q=="
)

func vectorClient() *scramClient {
	c := newScramClient(SCRAM{Username: "scouter,a=b", Password: "비밀 pencil,=1"})
	c.nonce = vectorNonce
	return c
}

func TestScramKafkaVector(t *testing.T) {
	c := vectorClient()
	if got := string(c.first()); got != vectorClientFirst {
		t.Fatalf("client first %q", got)
	}
	final, err := c.final([]byte(vectorServerFirst))
	if err != nil || string(final) != vectorClientFinal {
		t.Fatalf("client final %q %v", final, err)
	}
	if err = c.verify([]byte(vectorServerFinal)); err != nil {
		t.Fatal(err)
	}
}

func TestScramRejectsChallenge(t *testing.T) {
	for name, challenge := range map[string]string{
		"foreign nonce":    strings.Replace(vectorServerFirst, "r=rOpr", "r=xOpr", 1),
		"unextended nonce": "r=" + vectorNonce + ",s=MDEyMzQ1Njc4OWFiY2RlZg==,i=8192",
		"too few rounds":   strings.Replace(vectorServerFirst, "i=8192", "i=4095", 1),
		"too many rounds":  strings.Replace(vectorServerFirst, "i=8192", "i=100001", 1),
		"over 4 KiB":       "r=" + vectorNonce + "x,s=" + strings.Repeat("MDEy", 1024) + ",i=8192",
		"round overflow":   strings.Replace(vectorServerFirst, "i=8192", "i=99999999999999999999", 1),
		"bad salt":         strings.Replace(vectorServerFirst, "s=MDEy", "s=!!!!", 1),
		"empty salt":       "r=" + vectorNonce + "x,s=,i=8192",
		"mandatory ext":    "m=x," + vectorServerFirst,
		"server error":     "e=unknown-user",
		"empty":            "",
	} {
		c := vectorClient()
		c.first()
		if final, err := c.final([]byte(challenge)); !errors.Is(err, ErrAuthentication) || final != nil {
			t.Errorf("%s: %q %v", name, final, err)
		}
		if err := c.verify([]byte("v=")); !errors.Is(err, ErrAuthentication) {
			t.Errorf("%s: an exchange without a challenge verified: %v", name, err)
		}
	}
}

func TestScramAcceptsMostRounds(t *testing.T) {
	c := vectorClient()
	c.first()
	if _, err := c.final([]byte(strings.Replace(vectorServerFirst, "i=8192", "i=100000", 1))); err != nil {
		t.Fatal(err)
	}
}

func TestScramRejectsServerSignature(t *testing.T) {
	signature, _ := base64.StdEncoding.DecodeString(vectorServerFinal[2:])
	signature[len(signature)-1] ^= 1
	for name, final := range map[string]string{
		"one bit changed": "v=" + base64.StdEncoding.EncodeToString(signature),
		"truncated":       "v=" + base64.StdEncoding.EncodeToString(signature[:32]),
		"empty signature": "v=",
		"no signature":    "",
		"server error":    "e=invalid-proof",
		"not base64":      "v=!",
	} {
		c := vectorClient()
		c.first()
		if _, err := c.final([]byte(vectorServerFirst)); err != nil {
			t.Fatal(err)
		}
		if err := c.verify([]byte(final)); !errors.Is(err, ErrAuthentication) {
			t.Errorf("%s accepted: %v", name, err)
		}
	}
}

func TestScramNonceIsFresh(t *testing.T) {
	a, b := newScramClient(SCRAM{}), newScramClient(SCRAM{})
	if a.nonce == b.nonce || len(a.nonce) < 20 || strings.ContainsAny(a.nonce, ",") {
		t.Fatalf("nonces %q %q", a.nonce, b.nonce)
	}
}

func TestScramPasswordIsNeverFormatted(t *testing.T) {
	const secret = "s3cret-value"
	cfg := Config{SCRAM: &SCRAM{Username: "u", Password: secret}}
	raw, err := json.Marshal(cfg.SCRAM)
	if err != nil {
		t.Fatal(err)
	}
	out := []string{string(raw)}
	for _, verb := range []string{"%v", "%+v", "%#v", "%s", "%q", "%x", "%d"} {
		out = append(out, fmt.Sprintf(verb, cfg.SCRAM), fmt.Sprintf(verb, *cfg.SCRAM), fmt.Sprintf(verb, cfg))
	}
	for _, s := range out {
		if strings.Contains(s, secret) || strings.Contains(s, fmt.Sprintf("%x", secret)) {
			t.Errorf("password in %s", s)
		}
	}
}

func TestSaslAuthenticateResponseVersions(t *testing.T) {
	encode := func(version int16, code int16, lifetime int64) []byte {
		e := &encoder{}
		flex := version >= 2
		e.int16(code)
		if code == 0 {
			e.nullStrF(flex)
		} else {
			e.strF(flex, "refused")
		}
		if flex {
			e.compactBytes([]byte("token"))
		} else {
			e.nullableBytes([]byte("token"))
		}
		if version >= 1 {
			e.int64(lifetime)
		}
		e.tagsF(flex)
		return e.buf
	}
	for version := int16(0); version <= 2; version++ {
		body := encode(version, 0, 3600_000)
		token, lifetime, err := parseSaslAuthenticateResponse(version, body, defaultLimits)
		if err != nil || string(token) != "token" || (version >= 1) != (lifetime.Hours() == 1) {
			t.Fatalf("v%d: %q %v %v", version, token, lifetime, err)
		}
		for cut := range body {
			if _, _, err := parseSaslAuthenticateResponse(version, body[:cut], defaultLimits); err == nil {
				t.Fatalf("v%d truncated to %d accepted", version, cut)
			}
		}
		_, _, err = parseSaslAuthenticateResponse(version, encode(version, 58, 0), defaultLimits)
		var kerr Error
		if !errors.As(err, &kerr) || kerr.Code != 58 || !strings.Contains(err.Error(), "SASL_AUTHENTICATION_FAILED: refused") {
			t.Fatalf("v%d: %v", version, err)
		}
	}
	if _, lifetime, err := parseSaslAuthenticateResponse(1, encode(1, 0, 1<<62), defaultLimits); err != nil || lifetime <= 0 {
		t.Fatalf("huge lifetime %v %v", lifetime, err)
	}
	if _, _, err := parseSaslAuthenticateResponse(1, encode(1, 0, -1), defaultLimits); !errors.Is(err, ErrMalformed) {
		t.Fatalf("negative lifetime: %v", err)
	}
}
