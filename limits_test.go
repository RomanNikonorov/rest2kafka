package main

import (
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

func TestValidateBatchLimits(t *testing.T) {
	if err := validateBatchLimits(1000, 4096); err != nil {
		t.Fatalf("valid limits rejected: %v", err)
	}
	for _, tt := range []struct {
		name    string
		maxMsgs int
		maxKey  int
	}{
		{"zero max-messages", 0, 4096},
		{"negative max-messages", -1, 4096},
		{"zero max-key", 1000, 0},
		{"negative max-key", 1000, -1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if err := validateBatchLimits(tt.maxMsgs, tt.maxKey); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestValidateBatch(t *testing.T) {
	// Message-count limit.
	prev := *maxMessages
	*maxMessages = 2
	defer func() { *maxMessages = prev }()

	one := []MessageStructure{{Message: json.RawMessage(`{"a":1}`)}}
	if err := validateBatch(one); err != nil {
		t.Fatalf("1 message rejected: %v", err)
	}
	two := []MessageStructure{{Message: json.RawMessage(`{"a":1}`)}, {Message: json.RawMessage(`{"b":2}`)}}
	if err := validateBatch(two); err != nil {
		t.Fatalf("exactly max rejected: %v", err)
	}
	err := validateBatch(append(two, MessageStructure{Message: json.RawMessage(`{"c":3}`)}))
	if err == nil || !strings.Contains(err.Error(), "too many messages: 3, max 2") {
		t.Fatalf("unexpected error: %v", err)
	}

	// Key limit, counted in bytes.
	prevKey := *maxKeyBytes
	*maxKeyBytes = 4
	defer func() { *maxKeyBytes = prevKey }()

	if err := validateBatch([]MessageStructure{{Key: "abcd"}}); err != nil {
		t.Fatalf("key at limit rejected: %v", err)
	}
	err = validateBatch([]MessageStructure{{Key: "abcde"}})
	if err == nil || !strings.Contains(err.Error(), "message 0: key exceeds 4 bytes") {
		t.Fatalf("unexpected error: %v", err)
	}
	// Multi-byte UTF-8: "яя" is 4 bytes (at limit), "яяя" is 6 (over).
	if err := validateBatch([]MessageStructure{{Key: "яя"}}); err != nil {
		t.Fatalf("4-byte UTF-8 key rejected: %v", err)
	}
	err = validateBatch([]MessageStructure{{Key: "яяя"}})
	if err == nil || !strings.Contains(err.Error(), "key exceeds 4 bytes") {
		t.Fatalf("multi-byte key not counted in bytes: %v", err)
	}

	// Single message size limit: `{"a":"<padding>"}` with total length
	// exactly maxMessageBytes.
	exact := `{"a":"` + strings.Repeat("a", maxMessageBytes-8) + `"}`
	if len(exact) != maxMessageBytes {
		t.Fatalf("test setup: payload length %d != %d", len(exact), maxMessageBytes)
	}
	if err := validateBatch([]MessageStructure{{Message: json.RawMessage(exact)}}); err != nil {
		t.Fatalf("message at limit rejected: %v", err)
	}
	over := `{"a":"` + strings.Repeat("a", maxMessageBytes-7) + `"}`
	if len(over) != maxMessageBytes+1 {
		t.Fatalf("test setup: payload length %d != %d", len(over), maxMessageBytes+1)
	}
	err = validateBatch([]MessageStructure{{Message: json.RawMessage(over)}})
	want := fmt.Sprintf("message 0: message exceeds %d bytes", maxMessageBytes)
	if err == nil || !strings.Contains(err.Error(), want) {
		t.Fatalf("expected %q, got %v", want, err)
	}
}
