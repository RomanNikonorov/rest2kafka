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
		{"too long", strings.Repeat("a", 256), true},
		{"whitespace", "my topic", true},
		{"control char", "my\ttopic", true},
		{"underscore", "my_topic", false},
		{"dash", "my-topic", false},
		{"dot", "my.topic", false},
		{"numeric", "12345", false},
		{"reserved", "__consumer_offsets", true},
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
	good := make([]byte, 255)
	for i := range good {
		good[i] = 'a'
	}
	if err := validateTopic(string(good)); err != nil {
		t.Errorf("255-char valid topic rejected: %v", err)
	}
	tooLong := make([]byte, 256)
	for i := range tooLong {
		tooLong[i] = 'a'
	}
	if err := validateTopic(string(tooLong)); err == nil {
		t.Errorf("256-char topic should be rejected")
	}
}
