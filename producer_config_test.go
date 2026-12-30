package main

import (
	"testing"

	"github.com/IBM/sarama"
)

func TestNewProducerConfigSASL256(t *testing.T) {
	prev := scramHash
	scramHash = "256"
	defer func() { scramHash = prev }()

	conf, err := newProducerConfig()
	if err != nil {
		t.Fatalf("newProducerConfig: %v", err)
	}
	if conf.Net.SASL.Mechanism != sarama.SASLTypeSCRAMSHA256 {
		t.Fatalf("expected SCRAM-SHA-256, got %q", conf.Net.SASL.Mechanism)
	}
	if conf.Net.SASL.SCRAMClientGeneratorFunc == nil {
		t.Fatal("expected SCRAMClientGeneratorFunc to be set for 256")
	}
}

func TestNewProducerConfigSASL512(t *testing.T) {
	prev := scramHash
	scramHash = "512"
	defer func() { scramHash = prev }()

	conf, err := newProducerConfig()
	if err != nil {
		t.Fatalf("newProducerConfig: %v", err)
	}
	if conf.Net.SASL.Mechanism != sarama.SASLTypeSCRAMSHA512 {
		t.Fatalf("expected SCRAM-SHA-512, got %q", conf.Net.SASL.Mechanism)
	}
	if conf.Net.SASL.SCRAMClientGeneratorFunc == nil {
		t.Fatal("expected SCRAMClientGeneratorFunc to be set for 512")
	}
}

// SyncProducer has no fast flush path: with any non-zero Flush setting a
// small batch waits for the timer, so all three must stay zero.
func TestProducerConfigFlushesImmediately(t *testing.T) {
	conf, err := newProducerConfig()
	if err != nil {
		t.Fatalf("newProducerConfig: %v", err)
	}
	if conf.Producer.Flush.Frequency != 0 {
		t.Fatalf("Flush.Frequency must be 0, got %v", conf.Producer.Flush.Frequency)
	}
	if conf.Producer.Flush.Bytes != 0 {
		t.Fatalf("Flush.Bytes must be 0, got %d", conf.Producer.Flush.Bytes)
	}
	if conf.Producer.Flush.MaxMessages != 0 {
		t.Fatalf("Flush.MaxMessages must be 0, got %d", conf.Producer.Flush.MaxMessages)
	}
}

// sarama itself validates the whole configuration; this guards the
// preconditions the hardening relies on (flush, acks, idempotence).
func TestProducerConfigValid(t *testing.T) {
	conf, err := newProducerConfig()
	if err != nil {
		t.Fatalf("newProducerConfig: %v", err)
	}
	if err := conf.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

func TestProducerConfigIdempotent(t *testing.T) {
	conf, err := newProducerConfig()
	if err != nil {
		t.Fatalf("newProducerConfig: %v", err)
	}
	if !conf.Producer.Idempotent {
		t.Fatal("expected Producer.Idempotent to be true")
	}
	if conf.Net.MaxOpenRequests != 1 {
		t.Fatalf("Net.MaxOpenRequests = %d, want 1", conf.Net.MaxOpenRequests)
	}
}

// The sarama limit and the pre-send validation must share one constant,
// otherwise requests can pass one check and fail the other.
func TestProducerConfigMaxMessageBytes(t *testing.T) {
	conf, err := newProducerConfig()
	if err != nil {
		t.Fatalf("newProducerConfig: %v", err)
	}
	if conf.Producer.MaxMessageBytes != maxMessageBytes {
		t.Fatalf("Producer.MaxMessageBytes = %d, want the shared constant %d",
			conf.Producer.MaxMessageBytes, maxMessageBytes)
	}
}

func TestProducerConfigNetworkTimeouts(t *testing.T) {
	conf, err := newProducerConfig()
	if err != nil {
		t.Fatalf("newProducerConfig: %v", err)
	}
	if conf.Net.DialTimeout == 0 {
		t.Fatal("Net.DialTimeout must be set explicitly")
	}
	if conf.Net.ReadTimeout == 0 {
		t.Fatal("Net.ReadTimeout must be set explicitly")
	}
	if conf.Net.WriteTimeout == 0 {
		t.Fatal("Net.WriteTimeout must be set explicitly")
	}
	if err := conf.Validate(); err != nil {
		t.Fatalf("Validate: %v", err)
	}
}

// Full SASL happy path: SCRAM mechanism + generator + complete credentials
// must pass sarama's own validation (previously never checked together).
func TestProducerConfigSASLHappyPathValid(t *testing.T) {
	prev := scramHash
	scramHash = "256"
	defer func() { scramHash = prev }()

	conf, err := newProducerConfig()
	if err != nil {
		t.Fatalf("newProducerConfig: %v", err)
	}
	if err := configureSASL(conf, "user", "pass"); err != nil {
		t.Fatalf("configureSASL: %v", err)
	}
	if !conf.Net.SASL.Enable {
		t.Fatal("expected SASL enabled")
	}
	if err := conf.Validate(); err != nil {
		t.Fatalf("Validate with SCRAM credentials: %v", err)
	}
}
