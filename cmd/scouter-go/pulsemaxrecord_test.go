package main

import (
	"strings"
	"syscall"
	"testing"
	"time"
)

// The real main(): a size out of range ends the process with the option's
// name, an allowed one is logged, and the default logs nothing new.
func TestPulseMaxRecordStartup(t *testing.T) {
	conf := writeTestFile(t, "ext_plugin_pulse_kafka_servers=127.0.0.1:1\n")
	const size, topic, silent = "maximum record size", "WARNING: pulse: Kafka records above the default size", "WARNING: pulse: with acks=0"
	const flag = "--pulse-kafka-max-record-bytes"
	for _, tc := range []struct {
		name          string
		args          []string
		exit          int
		want, notWant []string
	}{
		{"not given", nil, 0, []string{"pulse enabled:"}, []string{size, topic, silent}},
		{"default", []string{flag + "=1048576"}, 0, []string{"pulse enabled:"}, []string{size, topic, silent}},
		{"lowest", []string{flag + "=131072"}, 0, []string{size + " 131072 bytes"}, []string{topic, silent}},
		{"highest", []string{flag + "=4194304"}, 0, []string{size + " 4194304 bytes", topic, silent}, nil},
		{"raised acks 1", []string{flag + "=1048577", "--pulse-kafka-acks=1"}, 0, []string{size + " 1048577 bytes", topic}, []string{silent}},
		{"too small", []string{flag + "=131071"}, 1, []string{flag + ": ", "131071 is outside 131072..4194304"}, []string{"pulse enabled:"}},
		{"too large", []string{flag + "=4194305"}, 1, []string{flag + ": ", "4194305 is outside"}, []string{"pulse enabled:"}},
		{"zero", []string{flag + "=0"}, 1, []string{flag + ": "}, []string{"pulse enabled:"}},
		{"negative", []string{flag + "=-1"}, 1, []string{flag + ": "}, []string{"pulse enabled:"}},
		{"scouter.conf", []string{"-conf", conf, flag + "=1048577"}, 0, []string{"pulse enabled:", size + " 1048577 bytes", topic, silent}, nil},
		{"scouter.conf too large", []string{"-conf", conf, flag + "=4194305"}, 1, []string{"4194305 is outside"}, []string{"pulse enabled:"}},
		{"unit", []string{flag + "=4MiB"}, 2, []string{"invalid value"}, []string{"pulse enabled:"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			args := tc.args
			if len(args) == 0 || args[0] != "-conf" { // else scouter.conf turns Pulse on
				args = append([]string{"-pulse-conf", conf}, args...)
			}
			s := startServer(t, t.TempDir(), nil, args...)
			if tc.exit == 0 {
				s.exitFile()
				s.cmd.Process.Signal(syscall.SIGTERM)
			}
			if code := s.wait(20 * time.Second); code != tc.exit {
				t.Errorf("exit code %d, want %d", code, tc.exit)
			}
			stdout, stderr := s.output()
			out := stdout + stderr
			for _, w := range tc.want {
				if !strings.Contains(out, w) {
					t.Errorf("no %q in:\n%s", w, out)
				}
			}
			for _, w := range tc.notWant {
				if strings.Contains(out, w) {
					t.Errorf("unexpected %q in:\n%s", w, out)
				}
			}
		})
	}
}
