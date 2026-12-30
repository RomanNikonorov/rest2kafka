package main

import (
	"fmt"
	"strings"
)

// topicAllowlist holds the topics clients may publish to, built at startup
// from -allowed-topics. A nil or empty set means any valid topic is allowed.
var topicAllowlist map[string]struct{}

// parseTopicAllowlist builds the set of topics a client may use. Empty
// elements are ignored; every entry must itself be a valid topic. Comparison
// at request time is exact and case-sensitive (as in Kafka); wildcards are
// not supported.
func parseTopicAllowlist(s string) (map[string]struct{}, error) {
	if strings.TrimSpace(s) == "" {
		return nil, nil
	}
	allow := make(map[string]struct{})
	for _, raw := range strings.Split(s, ",") {
		t := strings.TrimSpace(raw)
		if t == "" {
			continue
		}
		if err := validateTopic(t); err != nil {
			return nil, fmt.Errorf("allowed-topics: %w", err)
		}
		allow[t] = struct{}{}
	}
	return allow, nil
}
