package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"flag"
	"io"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"
)

const testKafkaPassword = "not-a-real-password"

func writeTestFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "f")
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func testCAFile(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{SerialNumber: big.NewInt(1), NotAfter: time.Now().Add(time.Hour), IsCA: true, BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, key.Public(), key)
	if err != nil {
		t.Fatal(err)
	}
	return writeTestFile(t, string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})))
}

func TestPulseSecurityFlags(t *testing.T) {
	ca, password := testCAFile(t), writeTestFile(t, testKafkaPassword+"\n")
	missing := filepath.Join(t.TempDir(), "missing")
	good, err := os.ReadFile(ca)
	if err != nil {
		t.Fatal(err)
	}
	// The second block of a bundle: not a certificate, and not even base64.
	notDER := writeTestFile(t, string(good)+string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("junk")})))
	notBase64 := writeTestFile(t, string(good)+"-----BEGIN CERTIFICATE-----\n!!!!\n-----END CERTIFICATE-----\n")
	cut := writeTestFile(t, string(good)+strings.Split(string(good), "-----END")[0])
	env := func(v string) *string { return &v }
	for _, tc := range []struct {
		name string
		args []string
		env  *string
		want string // "" valid, "off" no security, else part of the error
	}{
		{"nothing", nil, nil, "off"},
		{"tls off", []string{"--pulse-kafka-tls=false"}, nil, "off"},
		{"tls", []string{"--pulse-kafka-tls"}, nil, ""},
		{"tls and CA", []string{"--pulse-kafka-tls", "--pulse-kafka-tls-ca-file", ca}, nil, ""},
		{"password file", []string{"--pulse-kafka-sasl-username", "u", "--pulse-kafka-sasl-password-file", password}, nil, ""},
		{"password env", []string{"--pulse-kafka-sasl-username", "u"}, env(testKafkaPassword), ""},
		{"all", []string{"--pulse-kafka-tls", "--pulse-kafka-tls-ca-file", ca, "--pulse-kafka-sasl-username", "u", "--pulse-kafka-sasl-password-file", password}, nil, ""},
		{"CA without tls", []string{"--pulse-kafka-tls-ca-file", ca}, nil, "needs --pulse-kafka-tls"},
		{"missing CA", []string{"--pulse-kafka-tls", "--pulse-kafka-tls-ca-file", missing}, nil, "--pulse-kafka-tls-ca-file: open"},
		{"CA not PEM", []string{"--pulse-kafka-tls", "--pulse-kafka-tls-ca-file", password}, nil, "no PEM certificate"},
		{"bundle with a broken certificate", []string{"--pulse-kafka-tls", "--pulse-kafka-tls-ca-file", notDER}, nil, "--pulse-kafka-tls-ca-file: "},
		{"bundle with a broken PEM block", []string{"--pulse-kafka-tls", "--pulse-kafka-tls-ca-file", notBase64}, nil, "--pulse-kafka-tls-ca-file: "},
		{"bundle cut off in the second certificate", []string{"--pulse-kafka-tls", "--pulse-kafka-tls-ca-file", cut}, nil, "only 1 of 2 certificates"},
		{"empty CA", []string{"--pulse-kafka-tls", "--pulse-kafka-tls-ca-file="}, nil, "must not be empty"},
		{"user only", []string{"--pulse-kafka-sasl-username", "u"}, nil, "needs a password"},
		{"empty user", []string{"--pulse-kafka-sasl-username="}, nil, "must not be empty"},
		{"empty user with password", []string{"--pulse-kafka-sasl-username=", "--pulse-kafka-sasl-password-file", password}, nil, "must not be empty"},
		{"password file only", []string{"--pulse-kafka-tls", "--pulse-kafka-sasl-password-file", password}, nil, "without --pulse-kafka-sasl-username"},
		{"password env only", nil, env(testKafkaPassword), "without --pulse-kafka-sasl-username"},
		{"empty env", []string{"--pulse-kafka-sasl-username", "u"}, env(""), "PASSWORD is empty"},
		{"both passwords", []string{"--pulse-kafka-sasl-username", "u", "--pulse-kafka-sasl-password-file", password}, env(testKafkaPassword), "only one of"},
		{"missing password file", []string{"--pulse-kafka-sasl-username", "u", "--pulse-kafka-sasl-password-file", missing}, nil, "--pulse-kafka-sasl-password-file: open"},
		{"empty password file", []string{"--pulse-kafka-sasl-username", "u", "--pulse-kafka-sasl-password-file", writeTestFile(t, "\n")}, nil, "is empty"},
		{"two lines", []string{"--pulse-kafka-sasl-username", "u", "--pulse-kafka-sasl-password-file", writeTestFile(t, testKafkaPassword+"\nx\n")}, nil, "more than one line"},
		{"large password file", []string{"--pulse-kafka-sasl-username", "u", "--pulse-kafka-sasl-password-file", writeTestFile(t, strings.Repeat("x", 5000))}, nil, "larger than"},
	} {
		fs := flag.NewFlagSet("", flag.ContinueOnError)
		fs.SetOutput(io.Discard)
		f := registerPulseSecurityFlags(fs)
		if err := fs.Parse(tc.args); err != nil {
			t.Fatal(err)
		}
		explicit := map[string]bool{}
		fs.Visit(func(x *flag.Flag) { explicit[x.Name] = true })
		got, err := f.load(explicit, func(string) (string, bool) {
			if tc.env == nil {
				return "", false
			}
			return *tc.env, true
		})
		switch {
		case tc.want == "off":
			if got != nil || err != nil {
				t.Errorf("%s: %+v %v", tc.name, got, err)
			}
		case tc.want == "":
			if err != nil || got == nil {
				t.Errorf("%s: %+v %v", tc.name, got, err)
				continue
			}
			joined := strings.Join(tc.args, " ")
			if got.TLS != strings.Contains(joined, "--pulse-kafka-tls") || (got.RootCAs != nil) != strings.Contains(joined, "ca-file") || (got.SCRAM != nil) != strings.Contains(joined, "username") {
				t.Errorf("%s: %+v", tc.name, got)
			}
			if got.SCRAM != nil && (got.SCRAM.Username != "u" || got.SCRAM.Password != testKafkaPassword) {
				t.Errorf("%s: wrong account", tc.name)
			}
		default:
			if err == nil || got != nil || !strings.Contains(err.Error(), tc.want) {
				t.Errorf("%s: %v, want %q", tc.name, err, tc.want)
			}
			if err != nil && strings.Contains(err.Error(), testKafkaPassword) {
				t.Errorf("%s: password in %v", tc.name, err)
			}
		}
	}
}

// The real main(): what is logged at startup with and without the options,
// and that a configuration mistake ends the process before it collects.
func TestPulseSecurityStartup(t *testing.T) {
	password := writeTestFile(t, testKafkaPassword)
	conf := writeTestFile(t, "ext_plugin_pulse_enable=true\next_plugin_pulse_kafka_servers=127.0.0.1:1\n")
	off := writeTestFile(t, "ext_plugin_pulse_enable=false\next_plugin_pulse_kafka_servers=127.0.0.1:1\n")
	invalid := writeTestFile(t, "ext_plugin_pulse_enable=true\next_plugin_pulse_kafka_servers=127.0.0.1:1\nplugin_pulse_kafka_topic_partition_count=-5\n")
	missing := filepath.Join(t.TempDir(), "missing")
	for _, tc := range []struct {
		name          string
		args, env     []string
		exit          bool
		want, notWant string
	}{
		{"defaults", nil, nil, false, "pulse enabled:", "pulse kafka security"},
		{"scram without tls", []string{"--pulse-kafka-sasl-username", "u", "--pulse-kafka-sasl-password-file", password}, nil, false, "WARNING: pulse: Kafka SCRAM is on without TLS", ""},
		{"scram with tls", []string{"--pulse-kafka-tls", "--pulse-kafka-sasl-username", "u"}, []string{pulsePasswordEnv + "=" + testKafkaPassword}, false, "pulse kafka security: tls=true scram-sha-512=true", "SCRAM is on without TLS"},
		{"no password", []string{"--pulse-kafka-sasl-username", "u"}, nil, true, "needs a password", "pulse enabled:"},
		{"pulse off with missing files", []string{"-pulse-conf", off, "--pulse-kafka-tls", "--pulse-kafka-tls-ca-file", missing, "--pulse-kafka-sasl-username", "u", "--pulse-kafka-sasl-password-file", missing}, nil, false, "stream disabled", "pulse enabled:"},
		{"invalid pulse settings with missing files", []string{"-pulse-conf", invalid, "--pulse-kafka-tls", "--pulse-kafka-tls-ca-file", missing}, nil, false, "pulse disabled:", "pulse enabled:"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := startServer(t, t.TempDir(), tc.env, append([]string{"-pulse-conf", conf}, tc.args...)...)
			if tc.exit {
				if code := s.wait(20 * time.Second); code != 1 {
					t.Errorf("exit code %d", code)
				}
			} else {
				s.exitFile()
				s.cmd.Process.Signal(syscall.SIGTERM)
				if code := s.wait(20 * time.Second); code != 0 {
					t.Errorf("exit code %d", code)
				}
			}
			stdout, stderr := s.output()
			out := stdout + stderr
			if !strings.Contains(out, tc.want) || (tc.notWant != "" && strings.Contains(out, tc.notWant)) {
				t.Errorf("output:\n%s", out)
			}
			logs, _ := filepath.Glob(filepath.Join(s.logs, "*"))
			for _, path := range logs {
				raw, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				out += string(raw)
			}
			if strings.Contains(out, testKafkaPassword) {
				t.Error("password in the logs")
			}
		})
	}
}

// Options that protect nothing because Pulse is not configured are called out
// once; without them the log says nothing about security.
func TestPulseSecurityWithoutPulse(t *testing.T) {
	const warning = "WARNING: pulse: the Kafka TLS/SCRAM options are ignored"
	for _, tc := range []struct {
		name      string
		args, env []string
		want      int
	}{
		{"no options", nil, nil, 0},
		{"tls off", []string{"--pulse-kafka-tls=false"}, nil, 0},
		{"tls", []string{"--pulse-kafka-tls"}, nil, 1},
		{"files that do not exist", []string{"--pulse-kafka-tls", "--pulse-kafka-tls-ca-file", "missing", "--pulse-kafka-sasl-username", "u", "--pulse-kafka-sasl-password-file", "missing"}, nil, 1},
		{"password in the environment", nil, []string{pulsePasswordEnv + "=" + testKafkaPassword}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			s := startServer(t, t.TempDir(), tc.env, tc.args...)
			s.exitFile()
			s.cmd.Process.Signal(syscall.SIGTERM)
			if code := s.wait(20 * time.Second); code != 0 {
				t.Errorf("exit code %d", code)
			}
			stdout, stderr := s.output()
			out := stdout + stderr
			if n := strings.Count(out, warning); n != tc.want || strings.Contains(out, testKafkaPassword) {
				t.Errorf("%d warnings, want %d:\n%s", n, tc.want, out)
			}
		})
	}
}

// scouter.conf values may refer to the environment, and a Client that is
// allowed to edit the file can list them: the password must not be reachable,
// neither as ${name} nor through the missing-key fallback.
func TestConfCannotReadPulsePassword(t *testing.T) {
	t.Setenv(pulsePasswordEnv, testKafkaPassword)
	t.Setenv("SCOUTER_TEST_CONF_ENV", "visible")
	reference := "${" + pulsePasswordEnv + "}"
	path := writeTestFile(t, "server_id="+reference+"\nlog_dir=${SCOUTER_TEST_CONF_ENV}\n")
	s, err := openConf(path, true, "", nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if v, _ := s.Current().Value("server_id"); v != reference {
		t.Errorf("server_id %q", v)
	}
	if v, ok := s.Current().Get(pulsePasswordEnv); ok {
		t.Errorf("password reachable as a key: %q", v)
	}
	if v, _ := s.Current().Value("log_dir"); v != "visible" {
		t.Errorf("another variable is no longer replaced: %q", v)
	}
}
