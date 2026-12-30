package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/IBM/sarama/mocks"
)

func newRequest(body []byte) *http.Request {
	return httptest.NewRequest(http.MethodPost, "/send", io.NopCloser(bytes.NewReader(body)))
}

func TestHandlerSuccess(t *testing.T) {
	producer := mocks.NewSyncProducer(t, sarama.NewConfig())
	producer.ExpectSendMessageWithMessageCheckerFunctionAndSucceed(func(msg *sarama.ProducerMessage) error {
		enc, ok := msg.Value.(sarama.Encoder)
		if !ok {
			t.Fatalf("unexpected message value type %T", msg.Value)
		}
		got, _ := enc.Encode()
		if string(got) != `{"status":"paid"}` {
			t.Fatalf("unexpected message value %q", got)
		}
		return nil
	})

	req := newRequest([]byte(`{"topic":"orders","messages":[{"key":"order-42","message":{"status":"paid"}}]}`))
	handler := requestHandler(producer)
	rec := httptest.NewRecorder()
	handler(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	var result batchResult
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatalf("bad JSON response: %v", err)
	}
	if !result.Success || result.Sent != 1 || result.Failed != 0 {
		t.Fatalf("unexpected result: %+v", result)
	}
}

func TestHandlerSuccessManyMessages(t *testing.T) {
	producer := mocks.NewSyncProducer(t, sarama.NewConfig())
	var checked int
	for i := 0; i < 3; i++ {
		producer.ExpectSendMessageWithMessageCheckerFunctionAndSucceed(func(msg *sarama.ProducerMessage) error {
			checked++
			return nil
		})
	}

	req := newRequest([]byte(`{"topic":"orders","messages":[{"message":{"a":1}},{"message":{"b":2}},{"message":{"c":3}}]}`))
	handler := requestHandler(producer)
	rec := httptest.NewRecorder()
	handler(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	var result batchResult
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatalf("bad JSON response: %v", err)
	}
	if !result.Success || result.Sent != 3 || result.Failed != 0 {
		t.Fatalf("unexpected result: %+v (checked=%d)", result, checked)
	}
}

func TestHandlerTooLarge(t *testing.T) {
	// Enforce a tiny limit, then send a body larger than it.
	prev := *bodyLimit
	*bodyLimit = 16
	defer func() { *bodyLimit = prev }()

	producer := mocks.NewSyncProducer(t, sarama.NewConfig())
	req := newRequest([]byte(`{"topic":"orders","messages":[{"key":"k","message":{"status":"paid"}}]}`))
	handler := requestHandler(producer)
	rec := httptest.NewRecorder()
	handler(rec, req)

	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413 for oversized body, got %d", rec.Code)
	}
	var result batchResult
	_ = json.Unmarshal(rec.Body.Bytes(), &result)
	if result.Success {
		t.Fatalf("expected failure result for oversized body")
	}
}

func TestHandlerMalformedJSON(t *testing.T) {
	producer := mocks.NewSyncProducer(t, sarama.NewConfig())
	req := newRequest([]byte(`{not valid json`))
	handler := requestHandler(producer)
	rec := httptest.NewRecorder()
	handler(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for malformed JSON, got %d", rec.Code)
	}
	var result batchResult
	_ = json.Unmarshal(rec.Body.Bytes(), &result)
	if result.Success {
		t.Fatalf("expected failure result for malformed JSON")
	}
}

func TestHandlerInvalidTopic(t *testing.T) {
	producer := mocks.NewSyncProducer(t, sarama.NewConfig())
	req := newRequest([]byte(`{"topic":"","messages":[{"key":"k","message":{"a":1}}]}`))
	handler := requestHandler(producer)
	rec := httptest.NewRecorder()
	handler(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400 for invalid topic, got %d", rec.Code)
	}
	var result batchResult
	_ = json.Unmarshal(rec.Body.Bytes(), &result)
	if result.Success {
		t.Fatalf("expected failure result for invalid topic")
	}
}

func TestHandlerSendFailure(t *testing.T) {
	producer := mocks.NewSyncProducer(t, sarama.NewConfig())
	producer.ExpectSendMessageWithMessageCheckerFunctionAndFail(
		func(msg *sarama.ProducerMessage) error { return nil },
		errors.New("kafka: produce failed"),
	)
	req := newRequest([]byte(`{"topic":"orders","messages":[{"key":"k","message":{"a":1}}]}`))
	handler := requestHandler(producer)
	rec := httptest.NewRecorder()
	handler(rec, req)

	var result batchResult
	_ = json.Unmarshal(rec.Body.Bytes(), &result)
	if result.Success {
		t.Fatalf("expected failure result, got %+v", result)
	}
	if result.Failed != 1 {
		t.Fatalf("expected 1 failed, got %d", result.Failed)
	}
}

// A stalled Kafka must produce 504 with an unknown delivery status, not a
// hang: sent/failed stay 0 because the batch may still be delivered later.
func TestHandlerSendTimeout(t *testing.T) {
	prev := *sendTimeout
	*sendTimeout = 20 * time.Millisecond
	defer func() { *sendTimeout = prev }()

	p := blockingProducer{release: make(chan struct{})}
	req := newRequest([]byte(`{"topic":"orders","messages":[{"key":"k","message":{"a":1}}]}`))
	handler := requestHandler(p)
	rec := httptest.NewRecorder()
	handler(rec, req)
	close(p.release)

	if rec.Code != http.StatusGatewayTimeout {
		t.Fatalf("expected 504, got %d", rec.Code)
	}
	var result batchResult
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatalf("bad JSON response: %v", err)
	}
	if result.Success || result.Sent != 0 || result.Failed != 0 {
		t.Fatalf("unexpected result: %+v", result)
	}
}
