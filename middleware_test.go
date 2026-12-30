package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestLimitInflight(t *testing.T) {
	sem := make(chan struct{}, 1)
	entered := make(chan struct{})
	release := make(chan struct{})
	done := make(chan struct{})

	rec1 := httptest.NewRecorder()
	first := limitInflight(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		<-release
		w.WriteHeader(http.StatusOK)
		close(done)
	}, sem)
	go first(rec1, httptest.NewRequest(http.MethodPost, "/send", nil))
	<-entered

	rec2 := httptest.NewRecorder()
	second := limitInflight(func(w http.ResponseWriter, r *http.Request) {
		t.Error("second request must not reach next while the slot is busy")
	}, sem)
	second(rec2, httptest.NewRequest(http.MethodPost, "/send", nil))

	if rec2.Code != http.StatusServiceUnavailable {
		t.Fatalf("expected 503, got %d", rec2.Code)
	}
	if got := rec2.Header().Get("Retry-After"); got != "1" {
		t.Fatalf("expected Retry-After: 1, got %q", got)
	}
	if ct := rec2.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("expected application/json, got %q", ct)
	}

	close(release)
	<-done
	if rec1.Code != http.StatusOK {
		t.Fatalf("expected 200 for the first request, got %d", rec1.Code)
	}
}
