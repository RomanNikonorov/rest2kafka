package main

import (
	"errors"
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
