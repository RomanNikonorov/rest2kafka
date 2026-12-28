package main

import (
	"testing"

	"github.com/IBM/sarama"
)

func TestNewProducerConfigSASL256(t *testing.T) {
	prev := *encription
	*encription = "256"
	defer func() { *encription = prev }()

	conf := newProducerConfig()
	if conf.Net.SASL.Mechanism != sarama.SASLTypeSCRAMSHA256 {
		t.Fatalf("expected SCRAM-SHA-256, got %q", conf.Net.SASL.Mechanism)
	}
	if conf.Net.SASL.SCRAMClientGeneratorFunc == nil {
		t.Fatal("expected SCRAMClientGeneratorFunc to be set for 256")
	}
}

func TestNewProducerConfigSASL512(t *testing.T) {
	prev := *encription
	*encription = "512"
	defer func() { *encription = prev }()

	conf := newProducerConfig()
	if conf.Net.SASL.Mechanism != sarama.SASLTypeSCRAMSHA512 {
		t.Fatalf("expected SCRAM-SHA-512, got %q", conf.Net.SASL.Mechanism)
	}
	if conf.Net.SASL.SCRAMClientGeneratorFunc == nil {
		t.Fatal("expected SCRAMClientGeneratorFunc to be set for 512")
	}
}
