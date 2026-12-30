package main

import (
	"errors"
	"fmt"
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
	go func() {
		// net/http recovers handler panics per connection, but this
		// goroutine runs outside that protection: a panic inside sarama
		// must be turned into an error, not into a process crash.
		defer func() {
			if r := recover(); r != nil {
				done <- fmt.Errorf("send panic: %v", r)
			}
		}()
		done <- producer.SendMessages(msgs)
	}()
	timer := time.NewTimer(timeout)
	defer timer.Stop()
	select {
	case err := <-done:
		return err
	case <-timer.C:
		return errSendTimeout
	}
}
