package main

import (
	"errors"
	"fmt"
	"sort"
	"strings"

	"github.com/IBM/sarama"
)

// batchResult is the structured response returned to the REST client after a
// send attempt. We always send JSON, even on partial failure, so clients can
// reliably distinguish success from failure. The errors field carries stable
// public messages only: internal details (broker IDs, ACL texts, Go type
// names) go to the server log instead (CWE-209).
type batchResult struct {
	Sent    int      `json:"sent"`
	Failed  int      `json:"failed"`
	Errors  []string `json:"errors,omitempty"`
	Success bool     `json:"success"`
}

// statusResponse is the payload of the root endpoint: a minimal status
// answer for health checks, not a batch result.
type statusResponse struct {
	Status string `json:"status"`
}

func newResult() *batchResult {
	return &batchResult{Success: true}
}

// reasonCode maps a per-message send error to a stable public category. The
// raw error text (broker IDs, topic partitions, ACL messages) must never
// reach the client — the caller logs the full error instead.
func reasonCode(err error) string {
	if errors.Is(err, sarama.ErrMessageSizeTooLarge) {
		return "message too large"
	}
	var ke sarama.KError
	if errors.As(err, &ke) {
		switch ke {
		case sarama.ErrInvalidTopic:
			return "invalid topic"
		case sarama.ErrTopicAuthorizationFailed, sarama.ErrClusterAuthorizationFailed:
			return "not authorized"
		case sarama.ErrNotLeaderForPartition, sarama.ErrLeaderNotAvailable,
			sarama.ErrBrokerNotAvailable, sarama.ErrReplicaNotAvailable,
			sarama.ErrRequestTimedOut:
			return "broker unavailable"
		}
	}
	return "rejected by broker"
}

// appendSendResult records the outcome of a batch send in r. On partial
// failure the counts are exact: r.Sent is what the broker acked, r.Failed
// the rejected records, and Errors holds a single aggregated public line
// with per-category counts. The full error belongs to the server log.
func appendSendResult(r *batchResult, msgs []*sarama.ProducerMessage, err error) {
	if err == nil {
		// All messages acked.
		r.Sent += len(msgs)
		return
	}
	pe, ok := err.(sarama.ProducerErrors)
	if !ok || len(pe) == 0 {
		// Unknown failure; attribute to the whole batch.
		r.Failed = len(msgs)
		r.Errors = append(r.Errors, "send failed")
		r.Success = false
		return
	}
	// Failure paths overwrite the counts (the plan's formula assumes one
	// call per fresh result), unlike the accumulating success path above.
	counts := make(map[string]int)
	for _, e := range pe {
		counts[reasonCode(e.Err)]++
	}
	r.Failed = len(pe)
	r.Sent = len(msgs) - len(pe)
	type category struct {
		name string
		n    int
	}
	cats := make([]category, 0, len(counts))
	for name, n := range counts {
		cats = append(cats, category{name, n})
	}
	// Categories in descending count; ties broken by name for stable output.
	sort.Slice(cats, func(i, j int) bool {
		if cats[i].n != cats[j].n {
			return cats[i].n > cats[j].n
		}
		return cats[i].name < cats[j].name
	})
	parts := make([]string, 0, len(cats))
	for _, c := range cats {
		parts = append(parts, fmt.Sprintf("%s: %d", c.name, c.n))
	}
	r.Errors = append(r.Errors, fmt.Sprintf("send failed: %d of %d messages rejected (%s)",
		len(pe), len(msgs), strings.Join(parts, ", ")))
	r.Success = false
}
