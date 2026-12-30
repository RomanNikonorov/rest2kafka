package main

import (
	"errors"
	"time"

	"github.com/IBM/sarama"
)

var errSendTimeout = errors.New("send timeout: delivery status unknown")

// sendWithDeadline bounds how long the handler waits for Kafka acks. On
// timeout the delivery status is unknown: sarama cannot cancel an in-flight
// SendMessages, so the batch may still be delivered after we respond
// (at-least-once semantics) — sent/failed must stay 0 in that case.
func sendWithDeadline(producer sarama.SyncProducer, msgs []*sarama.ProducerMessage, timeout time.Duration) error {
	done := make(chan error, 1)
	go func() { done <- producer.SendMessages(msgs) }()
	select {
	case err := <-done:
		return err
	case <-time.After(timeout):
		return errSendTimeout
	}
}
