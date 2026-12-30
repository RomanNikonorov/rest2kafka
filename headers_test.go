package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

func checkSecurityHeaders(t *testing.T, rec *httptest.ResponseRecorder, tlsEnabled bool) {
	t.Helper()
	for header, want := range map[string]string{
		"X-Content-Type-Options": "nosniff",
		"X-Frame-Options":        "DENY",
		"Referrer-Policy":        "no-referrer",
		"Cache-Control":          "no-store",
	} {
		if got := rec.Header().Get(header); got != want {
			t.Fatalf("%s = %q, want %q (tls=%v)", header, got, want, tlsEnabled)
		}
	}
	hsts := rec.Header().Get("Strict-Transport-Security")
	if tlsEnabled && hsts == "" {
		t.Fatal("HSTS missing with TLS enabled")
	}
	if !tlsEnabled && hsts != "" {
		t.Fatalf("HSTS must be absent without TLS, got %q", hsts)
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("handler Content-Type overwritten: %q", ct)
	}
}

func TestWithSecurityHeaders(t *testing.T) {
	for _, tlsEnabled := range []bool{false, true} {
		// Success response.
		ok := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
		})
		rec := httptest.NewRecorder()
		withSecurityHeaders(tlsEnabled, ok).ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/", nil))
		checkSecurityHeaders(t, rec, tlsEnabled)

		// Error response.
		notFound := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			writeError(w, http.StatusNotFound, "not found")
		})
		rec404 := httptest.NewRecorder()
		withSecurityHeaders(tlsEnabled, notFound).ServeHTTP(rec404, httptest.NewRequest(http.MethodGet, "/nope", nil))
		if rec404.Code != http.StatusNotFound {
			t.Fatalf("expected 404, got %d", rec404.Code)
		}
		checkSecurityHeaders(t, rec404, tlsEnabled)
	}
}
