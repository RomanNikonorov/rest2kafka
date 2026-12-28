package main

import (
	"errors"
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
}

func TestAppendSendResultPartial(t *testing.T) {
	r := newResult()
	msgs := []*sarama.ProducerMessage{
		{Topic: "t", Value: sarama.StringEncoder("a")},
		{Topic: "t", Value: sarama.StringEncoder("b")},
	}
	appendSendResult(r, msgs, sarama.ProducerErrors{
		{Msg: msgs[0], Err: errors.New("boom")},
	})
	if r.Success || r.Sent != 0 || r.Failed != 1 {
		t.Fatalf("unexpected result: %+v", r)
	}
}
