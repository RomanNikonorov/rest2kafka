package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// swapAuditLog redirects the audit log into a buffer for the test duration.
func swapAuditLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	prev := auditLog
	auditLog = slog.New(slog.NewJSONHandler(&buf, nil))
	t.Cleanup(func() { auditLog = prev })
	return &buf
}

func TestWithAuditLogsRequest(t *testing.T) {
	buf := swapAuditLog(t)

	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if e := auditFrom(r.Context()); e != nil {
			e.Topic = "orders"
			e.Messages = 2
			e.Sent = 2
		}
		writeJSON(w, http.StatusOK, batchResult{Sent: 2, Failed: 0, Success: true})
	})

	body := `{"topic":"orders","messages":[{"message":"UNIQUE-BODY-MARKER"}]}`
	req := httptest.NewRequest(http.MethodPost, "/send", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer UNIQUE-AUTH-TOKEN")
	req.RemoteAddr = "203.0.113.7:54321"
	rec := httptest.NewRecorder()
	withAudit(inner).ServeHTTP(rec, req)

	var line map[string]any
	if err := json.Unmarshal(buf.Bytes(), &line); err != nil {
		t.Fatalf("audit line is not JSON: %v (%s)", err, buf.String())
	}
	for key, want := range map[string]any{
		"method":   "POST",
		"path":     "/send",
		"status":   float64(http.StatusOK),
		"topic":    "orders",
		"messages": float64(2),
		"sent":     float64(2),
		"remote":   "203.0.113.7",
	} {
		if line[key] != want {
			t.Fatalf("audit field %s = %v, want %v (line: %s)", key, line[key], want, buf.String())
		}
	}
	if _, ok := line["duration_ms"]; !ok {
		t.Fatalf("duration_ms missing (line: %s)", buf.String())
	}
	// Bodies and the Authorization header must never reach the log.
	if strings.Contains(buf.String(), "UNIQUE-BODY-MARKER") || strings.Contains(buf.String(), "UNIQUE-AUTH-TOKEN") {
		t.Fatalf("audit line leaks sensitive data: %s", buf.String())
	}
}

// A rejected request is still audited; the topic stays empty.
func TestWithAudit404(t *testing.T) {
	buf := swapAuditLog(t)

	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusNotFound, "not found")
	})
	req := httptest.NewRequest(http.MethodGet, "/nope", nil)
	req.RemoteAddr = "198.51.100.4:1234"
	rec := httptest.NewRecorder()
	withAudit(inner).ServeHTTP(rec, req)

	var line map[string]any
	if err := json.Unmarshal(buf.Bytes(), &line); err != nil {
		t.Fatalf("audit line is not JSON: %v (%s)", err, buf.String())
	}
	if line["path"] != "/nope" || line["status"] != float64(http.StatusNotFound) {
		t.Fatalf("unexpected line: %s", buf.String())
	}
	if line["topic"] != "" {
		t.Fatalf("topic must be empty for a rejected path: %s", buf.String())
	}
}

// 5xx responses are logged at WARN level.
func TestWithAuditWarnsOn5xx(t *testing.T) {
	buf := swapAuditLog(t)

	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		writeError(w, http.StatusServiceUnavailable, "server busy")
	})
	req := httptest.NewRequest(http.MethodPost, "/send", nil)
	rec := httptest.NewRecorder()
	withAudit(inner).ServeHTTP(rec, req)

	var line map[string]any
	if err := json.Unmarshal(buf.Bytes(), &line); err != nil {
		t.Fatalf("audit line is not JSON: %v (%s)", err, buf.String())
	}
	if line["level"] != "WARN" {
		t.Fatalf("expected WARN level for 503, got %v (line: %s)", line["level"], buf.String())
	}
}

// The handler itself fills the audit entry: topic and message count after
// decoding, sent/failed after the send.
func TestHandlerFillsAuditEntry(t *testing.T) {
	buf := swapAuditLog(t)

	req := newRequest([]byte(`{"topic":"orders","messages":[{"key":"k","message":{"a":1}}]}`))
	req.RemoteAddr = "203.0.113.7:1234"
	rec := httptest.NewRecorder()
	withAudit(requestHandler(producerErrorStub{err: errors.New("boom")})).ServeHTTP(rec, req)

	dec := json.NewDecoder(buf)
	var detail, reqLine map[string]any
	if err := dec.Decode(&detail); err != nil {
		t.Fatalf("send_failed line is not JSON: %v", err)
	}
	if err := dec.Decode(&reqLine); err != nil {
		t.Fatalf("http_request line is not JSON: %v", err)
	}
	if detail["msg"] != "send_failed" || detail["topic"] != "orders" || detail["total"] != float64(1) {
		t.Fatalf("unexpected send_failed line: %v", detail)
	}
	if reqLine["topic"] != "orders" || reqLine["messages"] != float64(1) ||
		reqLine["sent"] != float64(0) || reqLine["failed"] != float64(1) {
		t.Fatalf("unexpected http_request line: %v", reqLine)
	}
}

func TestRemoteIP(t *testing.T) {
	r := &http.Request{RemoteAddr: "203.0.113.7:54321"}
	if got := remoteIP(r); got != "203.0.113.7" {
		t.Fatalf("remoteIP = %q", got)
	}
	// Not host:port — the raw value is kept.
	r2 := &http.Request{RemoteAddr: "no-port"}
	if got := remoteIP(r2); got != "no-port" {
		t.Fatalf("remoteIP fallback = %q", got)
	}
}
