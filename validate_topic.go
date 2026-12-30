package main

import (
	"fmt"
	"regexp"
	"strings"
)

// validateTopic validates that a topic name is safe to use as a Kafka topic.
// It follows Apache Kafka's rules (org.apache.kafka.common.Topic):
// only LEGAL_CHARS [a-zA-Z0-9._-], length at most MAX_NAME_LENGTH = 249,
// and rejects "." / ".." and the "__" prefix of internal topics.
var topicPattern = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,249}$`)

func validateTopic(topic string) error {
	if topic == "" {
		return fmt.Errorf("topic must not be empty")
	}
	if !topicPattern.MatchString(topic) {
		return fmt.Errorf("invalid topic %q: only letters, digits, '.', '-' and '_' are allowed, 1-249 chars", topic)
	}
	if topic == "." || topic == ".." {
		return fmt.Errorf("topic %q is not allowed", topic)
	}
	if strings.HasPrefix(topic, "__") {
		return fmt.Errorf("topic %q uses the reserved \"__\" prefix", topic)
	}
	return nil
}
