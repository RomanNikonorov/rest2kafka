package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/IBM/sarama"
	"github.com/IBM/sarama/mocks"
)

// producerErrorStub mimics the real sync producer: every message fails with
// the same error, returned as sarama.ProducerErrors. The mocks package
// returns the raw error instead, which takes the unknown-failure branch of
// appendSendResult instead of the per-message categorization.
type producerErrorStub struct {
	sarama.SyncProducerContext
	err error
}

func (p producerErrorStub) SendMessagesContext(ctx context.Context, msgs []*sarama.ProducerMessage) error {
	pe := make(sarama.ProducerErrors, 0, len(msgs))
	for _, msg := range msgs {
		pe = append(pe, &sarama.ProducerError{Msg: msg, Err: p.err})
	}
	return pe
}

func newRequest(body []byte) *http.Request {
	req := httptest.NewRequest(http.MethodPost, "/send", io.NopCloser(bytes.NewReader(body)))
	req.Header.Set("Content-Type", "application/json")
	return req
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
	if !strings.Contains(rec.Body.String(), "request body too large") {
		t.Fatalf("expected public message, got %q", rec.Body.String())
	}
	// The audit wrapper breaks net/http's requestTooLarge hook, so the
	// handler must ask for close explicitly; otherwise the connection
	// would be reused with an unread body left.
	if got := rec.Header().Get("Connection"); got != "close" {
		t.Fatalf("Connection = %q, want close", got)
	}
	var result batchResult
	_ = json.Unmarshal(rec.Body.Bytes(), &result)
	if result.Success {
		t.Fatalf("expected failure result for oversized body")
	}
}

// A type-mismatch body used to answer with Go type names ("json: cannot
// unmarshal ... Go struct field ..."); the client must only see the public
// message, the raw error stays in the log.
func TestHandlerBadJSONDoesNotLeakDetails(t *testing.T) {
	producer := mocks.NewSyncProducer(t, sarama.NewConfig())
	req := newRequest([]byte(`{"topic":"orders","messages":"not-an-array"}`))
	handler := requestHandler(producer)
	rec := httptest.NewRecorder()
	handler(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "invalid JSON body") {
		t.Fatalf("expected public message, got %q", body)
	}
	for _, leak := range []string{"json:", "Go struct", "MessageStructure"} {
		if strings.Contains(body, leak) {
			t.Fatalf("response leaks %q: %s", leak, body)
		}
	}
}

func TestHandlerStrictJSON(t *testing.T) {
	msg := `{"message":{"a":1}}`
	tests := []struct {
		name     string
		body     string
		wantCode int
		wantErr  string
	}{
		{"trailing garbage", `{"topic":"orders","messages":[` + msg + `]}garbage`,
			http.StatusBadRequest, "unexpected data after JSON object"},
		{"two objects", `{"topic":"orders","messages":[` + msg + `]}{"topic":"orders","messages":[` + msg + `]}`,
			http.StatusBadRequest, "unexpected data after JSON object"},
		{"trailing newlines", `{"topic":"orders","messages":[` + msg + `]}` + "\n\n", http.StatusOK, ""},
		{"trailing spaces", `{"topic":"orders","messages":[` + msg + `]}   `, http.StatusOK, ""},
		{"empty messages", `{"topic":"orders","messages":[]}`,
			http.StatusBadRequest, "messages must not be empty"},
		{"null messages", `{"topic":"orders","messages":null}`,
			http.StatusBadRequest, "messages must not be empty"},
		{"missing messages", `{"topic":"orders"}`,
			http.StatusBadRequest, "messages must not be empty"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			producer := mocks.NewSyncProducer(t, sarama.NewConfig())
			if tt.wantCode == http.StatusOK {
				producer.ExpectSendMessageAndSucceed()
			}
			req := newRequest([]byte(tt.body))
			rec := httptest.NewRecorder()
			requestHandler(producer)(rec, req)
			if rec.Code != tt.wantCode {
				t.Fatalf("expected %d, got %d (body: %s)", tt.wantCode, rec.Code, rec.Body.String())
			}
			if tt.wantErr != "" && !strings.Contains(rec.Body.String(), tt.wantErr) {
				t.Fatalf("expected %q in body, got %s", tt.wantErr, rec.Body.String())
			}
		})
	}
}

// Unknown fields must stay ignored: the README promises that future fields
// do not break clients. The "header" field is part of the documented format.
func TestHandlerUnknownFieldsIgnored(t *testing.T) {
	producer := mocks.NewSyncProducer(t, sarama.NewConfig())
	producer.ExpectSendMessageAndSucceed()
	req := newRequest([]byte(`{"topic":"orders","messages":[{"message":{"a":1},"header":"h","future-field":"x"}]}`))
	rec := httptest.NewRecorder()
	requestHandler(producer)(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d (body: %s)", rec.Code, rec.Body.String())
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

// Broker-side error texts (ACL messages, broker IDs) must not reach the
// client; only stable public categories do.
func TestHandlerSendFailureDoesNotLeakDetails(t *testing.T) {
	req := newRequest([]byte(`{"topic":"orders","messages":[{"key":"k","message":{"a":1}}]}`))
	rec := httptest.NewRecorder()
	requestHandler(producerErrorStub{err: errors.New("kafka server: SASL Authentication failed")})(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "send failed") {
		t.Fatalf("expected aggregated public message, got %q", body)
	}
	for _, leak := range []string{"kafka server", "SASL"} {
		if strings.Contains(body, leak) {
			t.Fatalf("response leaks %q: %s", leak, body)
		}
	}
}

func TestHandlerMessageTooLarge(t *testing.T) {
	req := newRequest([]byte(`{"topic":"orders","messages":[{"key":"k","message":{"a":1}}]}`))
	rec := httptest.NewRecorder()
	requestHandler(producerErrorStub{err: sarama.ErrMessageSizeTooLarge})(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	body := rec.Body.String()
	if !strings.Contains(body, "message too large") {
		t.Fatalf("expected message too large category, got %q", body)
	}
}

// The batch is rejected before anything reaches sarama: the mock producer
// fails the test itself if it receives a message without an expectation.
func TestHandlerTooManyMessages(t *testing.T) {
	prev := *maxMessages
	*maxMessages = 1
	defer func() { *maxMessages = prev }()

	producer := mocks.NewSyncProducer(t, sarama.NewConfig())
	req := newRequest([]byte(`{"topic":"orders","messages":[{"message":{"a":1}},{"message":{"b":2}}]}`))
	rec := httptest.NewRecorder()
	requestHandler(producer)(rec, req)

	if rec.Code != http.StatusBadRequest {
		t.Fatalf("expected 400, got %d", rec.Code)
	}
	if !strings.Contains(rec.Body.String(), "too many messages: 2, max 1") {
		t.Fatalf("unexpected body: %s", rec.Body.String())
	}
}

func TestHandlerTopicAllowlist(t *testing.T) {
	prev := topicAllowlist
	defer func() { topicAllowlist = prev }()
	topicAllowlist = map[string]struct{}{"orders": {}}

	// Allowed topic passes.
	producer := mocks.NewSyncProducer(t, sarama.NewConfig())
	producer.ExpectSendMessageAndSucceed()
	req := newRequest([]byte(`{"topic":"orders","messages":[{"message":{"a":1}}]}`))
	rec := httptest.NewRecorder()
	requestHandler(producer)(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 for allowed topic, got %d (body: %s)", rec.Code, rec.Body.String())
	}

	// Topic outside the list is rejected before Kafka, without revealing
	// the list. Comparison is case-sensitive, as in Kafka.
	for _, topic := range []string{"events", "Orders"} {
		other := mocks.NewSyncProducer(t, sarama.NewConfig())
		req2 := newRequest([]byte(`{"topic":"` + topic + `","messages":[{"message":{"a":1}}]}`))
		rec2 := httptest.NewRecorder()
		requestHandler(other)(rec2, req2)
		if rec2.Code != http.StatusForbidden {
			t.Fatalf("expected 403 for topic %q outside the allowlist, got %d", topic, rec2.Code)
		}
		body := rec2.Body.String()
		if !strings.Contains(body, "topic not allowed") {
			t.Fatalf("unexpected body: %s", body)
		}
		if strings.Contains(body, "orders") {
			t.Fatalf("response reveals the allowlist: %s", body)
		}
	}
}

func TestHandlerEmptyAllowlistAllowsAnyTopic(t *testing.T) {
	prev := topicAllowlist
	defer func() { topicAllowlist = prev }()
	topicAllowlist = nil

	producer := mocks.NewSyncProducer(t, sarama.NewConfig())
	producer.ExpectSendMessageAndSucceed()
	req := newRequest([]byte(`{"topic":"anything","messages":[{"message":{"a":1}}]}`))
	rec := httptest.NewRecorder()
	requestHandler(producer)(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d (body: %s)", rec.Code, rec.Body.String())
	}
}

// A stalled Kafka must produce 504 with an unknown delivery status, not a
// hang: sent/failed stay 0 because the batch may still be delivered later.
func TestHandlerSendTimeout(t *testing.T) {
	prev := *sendTimeout
	*sendTimeout = 20 * time.Millisecond
	defer func() { *sendTimeout = prev }()

	req := newRequest([]byte(`{"topic":"orders","messages":[{"key":"k","message":{"a":1}}]}`))
	handler := requestHandler(blockingProducer{})
	rec := httptest.NewRecorder()
	handler(rec, req)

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

func TestHandlerMethodNotAllowed(t *testing.T) {
	producer := mocks.NewSyncProducer(t, sarama.NewConfig())
	handler := guardMethodAndContentType(requestHandler(producer))
	body := []byte(`{"topic":"orders","messages":[{"message":{"a":1}}]}`)
	for _, method := range []string{http.MethodGet, http.MethodPut, http.MethodDelete} {
		t.Run(method, func(t *testing.T) {
			req := httptest.NewRequest(method, "/send", io.NopCloser(bytes.NewReader(body)))
			req.Header.Set("Content-Type", "application/json")
			rec := httptest.NewRecorder()
			handler(rec, req)
			if rec.Code != http.StatusMethodNotAllowed {
				t.Fatalf("expected 405, got %d", rec.Code)
			}
			if got := rec.Header().Get("Allow"); got != http.MethodPost {
				t.Fatalf("Allow = %q, want POST", got)
			}
		})
	}
}

// The guard runs before the body is read: an oversized body on a wrong
// method must be rejected with 405, not 413.
func TestHandlerWrongMethodBeforeBodyRead(t *testing.T) {
	prev := *bodyLimit
	*bodyLimit = 8
	defer func() { *bodyLimit = prev }()

	producer := mocks.NewSyncProducer(t, sarama.NewConfig())
	req := httptest.NewRequest(http.MethodGet, "/send", io.NopCloser(bytes.NewReader(bytes.Repeat([]byte("x"), 64))))
	rec := httptest.NewRecorder()
	guardMethodAndContentType(requestHandler(producer))(rec, req)
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 before reading the body, got %d", rec.Code)
	}
}

func TestHandlerContentType(t *testing.T) {
	validBody := []byte(`{"topic":"orders","messages":[{"message":{"a":1}}]}`)
	tests := []struct {
		name        string
		contentType string
		wantCode    int
	}{
		{"text/plain", "text/plain", http.StatusUnsupportedMediaType},
		{"missing", "", http.StatusUnsupportedMediaType},
		{"json with charset", "application/json; charset=utf-8", http.StatusOK},
		{"mixed case", "Application/JSON", http.StatusOK},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			producer := mocks.NewSyncProducer(t, sarama.NewConfig())
			if tt.wantCode == http.StatusOK {
				producer.ExpectSendMessageAndSucceed()
			}
			req := httptest.NewRequest(http.MethodPost, "/send", io.NopCloser(bytes.NewReader(validBody)))
			if tt.contentType != "" {
				req.Header.Set("Content-Type", tt.contentType)
			}
			rec := httptest.NewRecorder()
			guardMethodAndContentType(requestHandler(producer))(rec, req)
			if rec.Code != tt.wantCode {
				t.Fatalf("expected %d, got %d (body: %s)", tt.wantCode, rec.Code, rec.Body.String())
			}
		})
	}
}

// The guard runs outside token authentication: an unauthenticated
// wrong-method request must get 405, not 401.
func TestGuardBeforeAuth(t *testing.T) {
	token := "0123456789abcdef"
	send := guardMethodAndContentType(requireToken(func(w http.ResponseWriter, r *http.Request) {
		t.Error("request must not reach the handler")
	}, token))

	rec := httptest.NewRecorder()
	send(rec, httptest.NewRequest(http.MethodGet, "/send", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405 before auth, got %d", rec.Code)
	}
}
