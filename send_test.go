package main

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/IBM/sarama/mocks"
)

// blockingProducer hangs in SendMessagesContext until the deadline fires.
type blockingProducer struct {
	sarama.SyncProducerContext
}

func (blockingProducer) SendMessagesContext(ctx context.Context, msgs []*sarama.ProducerMessage) error {
	<-ctx.Done()
	return ctx.Err()
}

func TestSendWithDeadlineTimeout(t *testing.T) {
	start := time.Now()
	err := sendWithDeadline(blockingProducer{}, nil, 20*time.Millisecond)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("expected context.DeadlineExceeded, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("timeout took too long: %v", elapsed)
	}
}

func TestSendWithDeadlineSuccess(t *testing.T) {
	producer := mocks.NewSyncProducer(t, sarama.NewConfig())
	producer.ExpectSendMessageAndSucceed()
	if err := sendWithDeadline(producer, []*sarama.ProducerMessage{{Topic: "t"}}, time.Second); err != nil {
		t.Fatalf("expected nil, got %v", err)
	}
}

func TestSendWithDeadlineFailurePassesThrough(t *testing.T) {
	producer := mocks.NewSyncProducer(t, sarama.NewConfig())
	producer.ExpectSendMessageAndFail(errors.New("boom"))
	err := sendWithDeadline(producer, []*sarama.ProducerMessage{{Topic: "t"}}, time.Second)
	if err == nil || !strings.Contains(err.Error(), "boom") {
		t.Fatalf("expected the producer error to pass through, got %v", err)
	}
}

// panicingProducer mimics a panic inside sarama (e.g. a corrupt frame).
type panicingProducer struct {
	sarama.SyncProducerContext
}

func (panicingProducer) SendMessagesContext(ctx context.Context, msgs []*sarama.ProducerMessage) error {
	panic("corrupt frame")
}

// The send runs on the handler goroutine, so net/http's per-connection
// recover applies: sendWithDeadline must propagate panics, not isolate
// them in a helper goroutine (which would crash the process).
func TestSendWithDeadlinePanicPropagates(t *testing.T) {
	defer func() {
		if r := recover(); r == nil {
			t.Fatal("expected panic to propagate to the caller")
		}
	}()
	_ = sendWithDeadline(panicingProducer{}, nil, time.Second)
}
