package main

import (
	"context"
	"time"

	"github.com/IBM/sarama"
)

// errSendTimeout is the public message for a fired send deadline: delivery
// status is unknown because the batch may still be delivered afterwards.
const errSendTimeout = "send timeout: delivery status unknown"

// sendWithDeadline bounds how long the handler waits for Kafka acks.
// SendMessagesContext returns once ctx is done; a message whose result
// never arrived has an unknown delivery status — it may still be delivered
// after we respond (at-least-once) — so on deadline the batch result keeps
// sent/failed at 0. Messages that were never submitted surface in the
// error as ErrMessageNotSubmitted; we still answer 504 for the whole batch
// (conservative: the client must not assume nothing was delivered).
// The call runs on the handler goroutine, so net/http's per-connection
// panic recovery applies — no extra goroutine, no leak.
func sendWithDeadline(producer sarama.SyncProducerContext, msgs []*sarama.ProducerMessage, timeout time.Duration) error {
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	return producer.SendMessagesContext(ctx, msgs)
}
