package main

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/IBM/sarama"
)

func TestAppendSendResultSuccess(t *testing.T) {
	r := newResult()
	msgs := []*sarama.ProducerMessage{
		{Topic: "t", Value: sarama.StringEncoder("a")},
		{Topic: "t", Value: sarama.StringEncoder("b")},
	}
	appendSendResult(r, msgs, nil)
	if !r.Success || r.Sent != 2 || r.Failed != 0 {
		t.Fatalf("unexpected result: %+v", r)
	}
}

func TestAppendSendResultFailure(t *testing.T) {
	r := newResult()
	msgs := []*sarama.ProducerMessage{
		{Topic: "t", Value: sarama.StringEncoder("a")},
	}
	appendSendResult(r, msgs, sarama.ProducerErrors{
		{Msg: msgs[0], Err: errors.New("boom")},
	})
	if r.Success || r.Sent != 0 || r.Failed != 1 {
		t.Fatalf("unexpected result: %+v", r)
	}
	if len(r.Errors) != 1 {
		t.Fatalf("expected 1 error, got %d", len(r.Errors))
	}
	if strings.Contains(r.Errors[0], "boom") {
		t.Fatalf("raw error text leaked into the response: %q", r.Errors[0])
	}
}

// Partial failure: the acked message counts as sent, the rejected one as
// failed; the client sees one aggregated public line, never the raw error.
func TestAppendSendResultPartial(t *testing.T) {
	r := newResult()
	msgs := []*sarama.ProducerMessage{
		{Topic: "t", Value: sarama.StringEncoder("a")},
		{Topic: "t", Value: sarama.StringEncoder("b")},
	}
	appendSendResult(r, msgs, sarama.ProducerErrors{
		{Msg: msgs[0], Err: errors.New("boom")},
	})
	if r.Success || r.Sent != 1 || r.Failed != 1 {
		t.Fatalf("unexpected result: %+v", r)
	}
	if len(r.Errors) != 1 {
		t.Fatalf("expected 1 public error line, got %d: %v", len(r.Errors), r.Errors)
	}
	if strings.Contains(r.Errors[0], "boom") {
		t.Fatalf("raw error text leaked into the response: %q", r.Errors[0])
	}
}

// Unknown (non-ProducerErrors) failure: the whole batch is attributed as
// failed with a generic public message.
func TestAppendSendResultUnknownFailure(t *testing.T) {
	r := newResult()
	msgs := []*sarama.ProducerMessage{
		{Topic: "t", Value: sarama.StringEncoder("a")},
		{Topic: "t", Value: sarama.StringEncoder("b")},
	}
	appendSendResult(r, msgs, errors.New("kafka: client has run out of available brokers"))
	if r.Success || r.Sent != 0 || r.Failed != 2 {
		t.Fatalf("unexpected result: %+v", r)
	}
	if len(r.Errors) != 1 || r.Errors[0] != "send failed" {
		t.Fatalf("expected a single generic public message, got %v", r.Errors)
	}
}

func TestReasonCode(t *testing.T) {
	msg := &sarama.ProducerMessage{Topic: "t"}
	tests := []struct {
		name string
		err  error
		want string
	}{
		{"message too large", sarama.ErrMessageSizeTooLarge, "message too large"},
		{"invalid topic", sarama.ErrInvalidTopic, "invalid topic"},
		{"topic authorization", sarama.ErrTopicAuthorizationFailed, "not authorized"},
		{"cluster authorization", sarama.ErrClusterAuthorizationFailed, "not authorized"},
		{"not leader", sarama.ErrNotLeaderForPartition, "broker unavailable"},
		{"leader not available", sarama.ErrLeaderNotAvailable, "broker unavailable"},
		{"broker not available", sarama.ErrBrokerNotAvailable, "broker unavailable"},
		{"replica not available", sarama.ErrReplicaNotAvailable, "broker unavailable"},
		{"request timed out", sarama.ErrRequestTimedOut, "broker unavailable"},
		{"unknown error", errors.New("boom"), "rejected by broker"},
		{"wrapped size error", fmt.Errorf("send: %w", sarama.ErrMessageSizeTooLarge), "message too large"},
		{"producer error unwrap", sarama.ProducerError{Msg: msg, Err: sarama.ErrTopicAuthorizationFailed}, "not authorized"},
		{"sasl failure", errors.New("kafka server: SASL Authentication failed"), "rejected by broker"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if got := reasonCode(tt.err); got != tt.want {
				t.Fatalf("reasonCode(%v) = %q, want %q", tt.err, got, tt.want)
			}
		})
	}
}
