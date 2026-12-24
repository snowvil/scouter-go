package kafka

import (
	"bytes"
	"crypto/hmac"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha512"
	"encoding/base64"
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// ErrAuthentication marks a SASL exchange that failed on either side: the
// broker refused the account, or the broker did not prove it knows it.
var ErrAuthentication = errors.New("kafka: SASL authentication failed")

const (
	scramMechanism = "SCRAM-SHA-512"
	// scramMinIterations is Kafka's own minimum (ScramMechanism); a lower
	// count would make a captured exchange cheaper to brute-force.
	// scramMaxIterations and scramMaxChallenge bound the CPU and memory spent on
	// a challenge: the server has not proved anything yet at that point.
	scramMinIterations = 4096
	scramMaxIterations = 100_000
	scramMaxChallenge  = 4 << 10
	// scramGS2Header is "no channel binding, no authzid", which is all Kafka
	// supports; scramChannelBinding is its base64 form in the final message.
	scramGS2Header      = "n,,"
	scramChannelBinding = "biws"
)

// SCRAM is a Kafka account used with SCRAM-SHA-512. Like the Java client, the
// name and password are used as plain UTF-8 without SASLprep.
type SCRAM struct {
	Username string
	Password string `json:"-"`
}

// Format keeps the password out of every fmt verb.
func (s SCRAM) Format(f fmt.State, _ rune) {
	fmt.Fprintf(f, "{Username:%s Password:<redacted>}", strconv.Quote(s.Username))
}

// scramClient is one RFC 5802 exchange. Methods are called in the order
// first, final, verify; a client is never reused.
type scramClient struct {
	account         SCRAM
	nonce           string
	firstBare       string
	serverSignature []byte
}

func newScramClient(account SCRAM) *scramClient {
	return &scramClient{account: account, nonce: rand.Text()}
}

var scramNameEscaper = strings.NewReplacer("=", "=3D", ",", "=2C")

func (c *scramClient) first() []byte {
	c.firstBare = "n=" + scramNameEscaper.Replace(c.account.Username) + ",r=" + c.nonce
	return []byte(scramGS2Header + c.firstBare)
}

// final checks the server's challenge and answers it with the client proof.
func (c *scramClient) final(serverFirst []byte) ([]byte, error) {
	if len(serverFirst) > scramMaxChallenge {
		return nil, fmt.Errorf("%w: SCRAM challenge larger than %d bytes", ErrAuthentication, scramMaxChallenge)
	}
	fields := strings.SplitN(string(serverFirst), ",", 4)
	// Exactly r, s, i in this order. RFC 5802 makes a leading m= (mandatory
	// extension) fatal; Kafka sends no optional extension after i=.
	if len(fields) != 3 || !strings.HasPrefix(fields[0], "r=") || !strings.HasPrefix(fields[1], "s=") || !strings.HasPrefix(fields[2], "i=") {
		return nil, fmt.Errorf("%w: malformed SCRAM challenge", ErrAuthentication)
	}
	nonce := fields[0][2:]
	if len(nonce) <= len(c.nonce) || !strings.HasPrefix(nonce, c.nonce) {
		return nil, fmt.Errorf("%w: SCRAM nonce does not continue the client nonce", ErrAuthentication)
	}
	salt, err := base64.StdEncoding.DecodeString(fields[1][2:])
	if err != nil || len(salt) == 0 {
		return nil, fmt.Errorf("%w: malformed SCRAM salt", ErrAuthentication)
	}
	iterations, err := strconv.Atoi(fields[2][2:])
	if err != nil || iterations < scramMinIterations || iterations > scramMaxIterations {
		return nil, fmt.Errorf("%w: SCRAM iteration count outside [%d,%d]", ErrAuthentication, scramMinIterations, scramMaxIterations)
	}
	salted, err := pbkdf2.Key(sha512.New, c.account.Password, salt, iterations, sha512.Size)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrAuthentication, err)
	}
	clientKey := scramHMAC(salted, "Client Key")
	storedKey := sha512.Sum512(clientKey)
	withoutProof := "c=" + scramChannelBinding + ",r=" + nonce
	authMessage := c.firstBare + "," + string(serverFirst) + "," + withoutProof
	proof := scramHMAC(storedKey[:], authMessage)
	for i := range proof {
		proof[i] ^= clientKey[i]
	}
	c.serverSignature = scramHMAC(scramHMAC(salted, "Server Key"), authMessage)
	return []byte(withoutProof + ",p=" + base64.StdEncoding.EncodeToString(proof)), nil
}

// verify accepts the server only with the signature that proves it holds the
// account's credentials.
func (c *scramClient) verify(serverFinal []byte) error {
	encoded, ok := bytes.CutPrefix(serverFinal, []byte("v="))
	if !ok {
		return fmt.Errorf("%w: no SCRAM server signature", ErrAuthentication)
	}
	signature, err := base64.StdEncoding.DecodeString(string(encoded))
	if err != nil || c.serverSignature == nil || !hmac.Equal(signature, c.serverSignature) {
		return fmt.Errorf("%w: wrong SCRAM server signature", ErrAuthentication)
	}
	return nil
}

func scramHMAC(key []byte, message string) []byte {
	m := hmac.New(sha512.New, key)
	m.Write([]byte(message))
	return m.Sum(nil)
}
