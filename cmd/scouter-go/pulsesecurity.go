package main

import (
	"bytes"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"

	"github.com/snowvil/scouter-go/internal/pulse"
	"github.com/snowvil/scouter-go/internal/pulse/kafka"
	"github.com/snowvil/scouter-go/internal/server"
)

// pulsePasswordEnv is the alternative to --pulse-kafka-sasl-password-file.
// There is deliberately no flag or scouter.conf key for the value: the command
// line is visible to other users and Clients can read scouter.conf.
const pulsePasswordEnv = "SCOUTER_PULSE_KAFKA_SASL_PASSWORD"

// confLookupEnv is the environment scouter.conf may refer to (${name} and the
// missing-key fallback). It hides the password: a Client that may write
// scouter.conf could otherwise read it back through a listed setting.
func confLookupEnv(name string) (string, bool) {
	if name == pulsePasswordEnv {
		return "", false
	}
	return os.LookupEnv(name)
}

const maxPasswordFileBytes = 4 << 10

// pulseSecurityFlags are the opt-in TLS and SCRAM-SHA-512 options of the
// Pulse Kafka connections. With none of them (and no password in the
// environment) load returns nil and the connections stay plain TCP.
type pulseSecurityFlags struct {
	tls                            bool
	caFile, username, passwordFile string
}

const (
	flagPulseTLS          = "pulse-kafka-tls"
	flagPulseCAFile       = "pulse-kafka-tls-ca-file"
	flagPulseUsername     = "pulse-kafka-sasl-username"
	flagPulsePasswordFile = "pulse-kafka-sasl-password-file"
)

func registerPulseSecurityFlags(fs *flag.FlagSet) *pulseSecurityFlags {
	f := &pulseSecurityFlags{}
	fs.BoolVar(&f.tls, flagPulseTLS, false, "connect to the Pulse Kafka brokers with TLS 1.2+; the certificate chain and host name are always verified (off: plain TCP)")
	fs.StringVar(&f.caFile, flagPulseCAFile, "", "PEM file of the CAs that sign the broker certificates, used instead of the system trust store (needs --"+flagPulseTLS+")")
	fs.StringVar(&f.username, flagPulseUsername, "", "authenticate to the Pulse Kafka brokers as this user with SASL/SCRAM-SHA-512 (off when not given)")
	fs.StringVar(&f.passwordFile, flagPulsePasswordFile, "", "file holding the SCRAM password on one line; alternatively set the environment variable "+pulsePasswordEnv)
	return f
}

// given reports whether any of the options was used, valid or not.
func (f *pulseSecurityFlags) given(explicit map[string]bool, lookupEnv func(string) (string, bool)) bool {
	_, envSet := lookupEnv(pulsePasswordEnv)
	return f.tls || explicit[flagPulseCAFile] || explicit[flagPulseUsername] || explicit[flagPulsePasswordFile] || envSet
}

// load validates the options together and reads the files. An option given
// with an empty value is an error, not "off": it is usually an unset variable
// in a start script, and ignoring it would connect without protection.
func (f *pulseSecurityFlags) load(explicit map[string]bool, lookupEnv func(string) (string, bool)) (*server.PulseSecurity, error) {
	for name, value := range map[string]string{flagPulseCAFile: f.caFile, flagPulseUsername: f.username, flagPulsePasswordFile: f.passwordFile} {
		if explicit[name] && value == "" {
			return nil, fmt.Errorf("--%s must not be empty", name)
		}
	}
	envPassword, envSet := lookupEnv(pulsePasswordEnv)
	if !f.tls && f.caFile != "" {
		return nil, fmt.Errorf("--%s needs --%s", flagPulseCAFile, flagPulseTLS)
	}
	if f.username == "" && (f.passwordFile != "" || envSet) {
		return nil, fmt.Errorf("a Pulse Kafka password is configured without --%s", flagPulseUsername)
	}
	if !f.tls && f.username == "" {
		return nil, nil
	}
	s := &server.PulseSecurity{TLS: f.tls}
	if f.caFile != "" {
		var err error
		if s.RootCAs, err = readCAFile(f.caFile); err != nil {
			return nil, fmt.Errorf("--%s: %w", flagPulseCAFile, err)
		}
	}
	if f.username != "" {
		password := envPassword
		switch {
		case f.passwordFile != "" && envSet:
			return nil, fmt.Errorf("set only one of --%s and %s", flagPulsePasswordFile, pulsePasswordEnv)
		case f.passwordFile != "":
			var err error
			if password, err = readPasswordFile(f.passwordFile); err != nil {
				return nil, fmt.Errorf("--%s: %w", flagPulsePasswordFile, err)
			}
		case !envSet:
			return nil, fmt.Errorf("--%s needs a password: --%s or %s", flagPulseUsername, flagPulsePasswordFile, pulsePasswordEnv)
		case password == "":
			return nil, fmt.Errorf("%s is empty", pulsePasswordEnv)
		}
		s.SCRAM = &kafka.SCRAM{Username: f.username, Password: password}
	}
	return s, nil
}

// readCAFile reads every certificate of a PEM file. Unlike
// CertPool.AppendCertsFromPEM it refuses a file with a damaged block instead
// of skipping it, which would show up only later as an unknown CA.
func readCAFile(path string) (*x509.CertPool, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	pool, read := x509.NewCertPool(), 0
	for rest := raw; ; {
		var block *pem.Block
		if block, rest = pem.Decode(rest); block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		if cert, err := x509.ParseCertificate(block.Bytes); err == nil {
			pool.AddCert(cert)
			read++
		}
	}
	if read == 0 {
		return nil, fmt.Errorf("no PEM certificate in %s", path)
	}
	if want := bytes.Count(raw, []byte("-----BEGIN CERTIFICATE-----")); read != want {
		return nil, fmt.Errorf("%s: only %d of %d certificates are readable", path, read, want)
	}
	return pool, nil
}

// loadPulseSecurity reads the options only for a stream that will start: a
// disabled one needs no files, and values that do not parse only turn Pulse
// off (server.Open logs why).
func loadPulseSecurity(f *pulseSecurityFlags, explicit map[string]bool, values map[string]string) (*server.PulseSecurity, error) {
	if conf, err := pulse.ParseJavaConfig(values); err != nil || !conf.Enable {
		return nil, nil
	}
	return f.load(explicit, os.LookupEnv)
}

// readPasswordFile returns the single line of the file without its line end.
// Other white space is part of the password. Errors never quote the content.
func readPasswordFile(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxPasswordFileBytes+1))
	if err != nil {
		return "", err
	}
	if len(raw) > maxPasswordFileBytes {
		return "", fmt.Errorf("%s is larger than %d bytes", path, maxPasswordFileBytes)
	}
	raw = bytes.TrimSuffix(bytes.TrimSuffix(raw, []byte("\n")), []byte("\r"))
	if len(raw) == 0 {
		return "", fmt.Errorf("%s is empty", path)
	}
	if bytes.ContainsAny(raw, "\r\n") {
		return "", errors.New(path + " has more than one line")
	}
	return string(raw), nil
}
