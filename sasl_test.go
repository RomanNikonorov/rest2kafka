package main

import (
	"strings"
	"testing"

	"github.com/IBM/sarama"
)

func TestConfigureSASL(t *testing.T) {
	tests := []struct {
		name       string
		user, pass string
		wantErr    bool
		wantEnable bool
	}{
		{name: "both empty", user: "", pass: "", wantErr: false, wantEnable: false},
		{name: "user only fails closed", user: "user", pass: "", wantErr: true, wantEnable: false},
		{name: "password only fails closed", user: "", pass: "pass", wantErr: true, wantEnable: false},
		{name: "both set", user: "user", pass: "pass", wantErr: false, wantEnable: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			conf := sarama.NewConfig()
			conf.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA256

			err := configureSASL(conf, tt.user, tt.pass)
			if (err != nil) != tt.wantErr {
				t.Fatalf("configureSASL() error = %v, wantErr %v", err, tt.wantErr)
			}
			if conf.Net.SASL.Enable != tt.wantEnable {
				t.Fatalf("SASL.Enable = %v, want %v", conf.Net.SASL.Enable, tt.wantEnable)
			}
			if tt.wantEnable {
				if !conf.Net.SASL.Handshake {
					t.Fatal("expected SASL.Handshake to be true")
				}
				if conf.Net.SASL.User != tt.user || conf.Net.SASL.Password != tt.pass {
					t.Fatalf("credentials not applied: user=%q", conf.Net.SASL.User)
				}
			}
			// The mechanism is chosen by newProducerConfig and must stay untouched.
			if conf.Net.SASL.Mechanism != sarama.SASLTypeSCRAMSHA256 {
				t.Fatalf("Mechanism changed: %q", conf.Net.SASL.Mechanism)
			}
		})
	}
}

// An incomplete pair must abort at startup without dialing any broker.
func TestNewSyncProducerIncompleteSASLFails(t *testing.T) {
	prevUser, prevPass := saslUsername, saslPassword
	saslUsername, saslPassword = "user", ""
	defer func() { saslUsername, saslPassword = prevUser, prevPass }()

	_, err := newSyncProducer()
	if err == nil || !strings.Contains(err.Error(), "SASL credentials incomplete") {
		t.Fatalf("expected 'SASL credentials incomplete' error, got %v", err)
	}
}
