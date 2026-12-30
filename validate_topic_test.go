package main

import (
	"strings"
	"testing"
)

func TestValidateTopic(t *testing.T) {
	cases := []struct {
		name  string
		topic string
		err   bool
	}{
		{"empty", "", true},
		{"too long", strings.Repeat("a", 250), true},
		{"whitespace", "my topic", true},
		{"control char", "my\ttopic", true},
		{"newline", "t\n", true},
		{"dollar in middle", "my$topic", true},
		{"dollar at end", "orders$", true},
		{"single dot", ".", true},
		{"double dot", "..", true},
		{"double underscore prefix", "__foo", true},
		{"internal topic", "__transaction_state", true},
		{"reserved", "__consumer_offsets", true},
		{"underscore", "my_topic", false},
		{"dash", "my-topic", false},
		{"dot", "my.topic", false},
		{"numeric", "12345", false},
		{"leading single underscore", "_leading_ok", false},
		{"complex ok", "orders-2026.01", false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			err := validateTopic(c.topic)
			if c.err && err == nil {
				t.Errorf("expected error for topic %q, got nil", c.topic)
			}
			if !c.err && err != nil {
				t.Errorf("unexpected error for topic %q: %v", c.topic, err)
			}
		})
	}
}

func TestValidateTopicBoundaryLength(t *testing.T) {
	good := make([]byte, 249)
	for i := range good {
		good[i] = 'a'
	}
	if err := validateTopic(string(good)); err != nil {
		t.Errorf("249-char valid topic rejected: %v", err)
	}
	tooLong := make([]byte, 250)
	for i := range tooLong {
		tooLong[i] = 'a'
	}
	if err := validateTopic(string(tooLong)); err == nil {
		t.Errorf("250-char topic should be rejected")
	}
}
