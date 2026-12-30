package main

import "testing"

func TestParseTopicAllowlist(t *testing.T) {
	empty, err := parseTopicAllowlist("")
	if err != nil || empty != nil {
		t.Fatalf("empty string: got %v, %v", empty, err)
	}
	blank, err := parseTopicAllowlist("   ")
	if err != nil || blank != nil {
		t.Fatalf("blank string: got %v, %v", blank, err)
	}

	allow, err := parseTopicAllowlist("a, b ,c")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(allow) != 3 {
		t.Fatalf("expected 3 entries, got %d: %v", len(allow), allow)
	}
	for _, topic := range []string{"a", "b", "c"} {
		if _, ok := allow[topic]; !ok {
			t.Fatalf("missing entry %q", topic)
		}
	}

	// Empty elements are ignored.
	allow, err = parseTopicAllowlist("a,,b")
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if len(allow) != 2 {
		t.Fatalf("expected 2 entries, got %d: %v", len(allow), allow)
	}

	// Every entry must itself be a valid topic.
	for _, bad := range []string{"bad topic", "__x", "."} {
		if _, err := parseTopicAllowlist(bad); err == nil {
			t.Fatalf("expected error for %q", bad)
		}
	}
}
