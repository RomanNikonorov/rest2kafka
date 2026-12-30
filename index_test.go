package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestServeIndex(t *testing.T) {
	// GET / — status answer, JSON content type.
	rec := httptest.NewRecorder()
	serveIndex(rec, httptest.NewRequest(http.MethodGet, "/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d", rec.Code)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("Content-Type = %q", ct)
	}
	var status statusResponse
	if err := json.Unmarshal(rec.Body.Bytes(), &status); err != nil {
		t.Fatalf("bad JSON response: %v", err)
	}
	if status.Status != "ok" {
		t.Fatalf("unexpected body: %s", rec.Body.String())
	}

	// HEAD / — 200 with an empty body.
	rec = httptest.NewRecorder()
	serveIndex(rec, httptest.NewRequest(http.MethodHead, "/", nil))
	if rec.Code != http.StatusOK || rec.Body.Len() != 0 {
		t.Fatalf("HEAD /: code %d, body %q", rec.Code, rec.Body.String())
	}

	// Any other method — 405 with Allow.
	rec = httptest.NewRecorder()
	serveIndex(rec, httptest.NewRequest(http.MethodPost, "/", nil))
	if rec.Code != http.StatusMethodNotAllowed {
		t.Fatalf("expected 405, got %d", rec.Code)
	}
	if allow := rec.Header().Get("Allow"); allow != "GET, HEAD" {
		t.Fatalf("Allow = %q, want %q", allow, "GET, HEAD")
	}

	// Foreign path — 404 without echoing the path back.
	rec = httptest.NewRecorder()
	serveIndex(rec, httptest.NewRequest(http.MethodGet, "/nope", nil))
	if rec.Code != http.StatusNotFound {
		t.Fatalf("expected 404, got %d", rec.Code)
	}
	if strings.Contains(rec.Body.String(), "nope") {
		t.Fatalf("path echoed in response: %s", rec.Body.String())
	}
	var result batchResult
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil || result.Success {
		t.Fatalf("unexpected body: %s", rec.Body.String())
	}
}
