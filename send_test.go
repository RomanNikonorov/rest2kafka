package main

import (
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/IBM/sarama/mocks"
)

// blockingProducer hangs in SendMessages until released.
type blockingProducer struct {
	sarama.SyncProducer
	release chan struct{}
}

func (p blockingProducer) SendMessages(msgs []*sarama.ProducerMessage) error {
	<-p.release
	return nil
}

func TestSendWithDeadlineTimeout(t *testing.T) {
	p := blockingProducer{release: make(chan struct{})}
	start := time.Now()
	err := sendWithDeadline(p, nil, 20*time.Millisecond)
	if !errors.Is(err, errSendTimeout) {
		t.Fatalf("expected errSendTimeout, got %v", err)
	}
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Fatalf("timeout took too long: %v", elapsed)
	}
	close(p.release) // let the goroutine drain the buffered channel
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
	if err == nil {
		t.Fatal("expected the producer error to pass through")
	}
}

// panicingProducer mimics a panic inside sarama (e.g. a corrupt frame).
type panicingProducer struct {
	sarama.SyncProducer
}

func (panicingProducer) SendMessages(msgs []*sarama.ProducerMessage) error {
	panic("corrupt frame")
}

// A panic must become an error, not a process crash: the goroutine runs
// outside net/http's per-connection recover.
func TestSendWithDeadlinePanic(t *testing.T) {
	err := sendWithDeadline(panicingProducer{}, nil, time.Second)
	if err == nil || !strings.Contains(err.Error(), "send panic") {
		t.Fatalf("expected 'send panic' error, got %v", err)
	}
}
