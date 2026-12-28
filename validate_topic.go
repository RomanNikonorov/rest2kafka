package main

import (
	"fmt"
	"regexp"
)

// validateTopic validates that a topic name is safe to use as a Kafka topic.
// It enforces the same constraints as Kafka itself (max 255 bytes, no empty
// string, and only printable characters except whitespace and a dot) and
// rejects reserved names like "__consumer_offsets".
var topicPattern = regexp.MustCompile(`^[a-zA-Z0-9\._\-$]{1,255}$`)

func validateTopic(topic string) error {
	if topic == "" {
		return fmt.Errorf("topic must not be empty")
	}
	if !topicPattern.MatchString(topic) {
		return fmt.Errorf("invalid topic %q: only letters, digits, '.', '-' and '_' are allowed, 1-255 chars", topic)
	}
	if topic == "__consumer_offsets" {
		return fmt.Errorf("topic %q is reserved", topic)
	}
	return nil
}
