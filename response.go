package main

import (
	"github.com/IBM/sarama"
)

// batchResult is the structured response returned to the REST client after a
// send attempt. We always send JSON, even on partial failure, so clients can
// reliably distinguish success from failure.
type batchResult struct {
	Sent    int      `json:"sent"`
	Failed  int      `json:"failed"`
	Errors  []string `json:"errors,omitempty"`
	Success bool     `json:"success"`
}

func newResult() *batchResult {
	return &batchResult{Success: true}
}

func appendSendResult(r *batchResult, msgs []*sarama.ProducerMessage, err error) {
	if err == nil {
		// All messages acked.
		r.Sent += len(msgs)
		return
	}
	pe, ok := err.(sarama.ProducerErrors)
	if !ok || len(pe) == 0 {
		// Unknown failure; attribute to the whole batch.
		r.Failed += len(msgs)
		r.Errors = append(r.Errors, err.Error())
		r.Success = false
		return
	}
	for _, e := range pe {
		r.Failed++
		r.Errors = append(r.Errors, e.Error())
	}
	r.Success = false
}
