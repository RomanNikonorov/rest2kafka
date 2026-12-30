package main

import (
	"mime"
	"net/http"
)

// guardMethodAndContentType rejects requests that are not POST with an
// application/json body before anything else touches them: a wrong-method
// request must not spend the read limit, and a form POST from another page
// (text/plain needs no CORS preflight) must never be parsed as JSON. The
// explicit check is required because the "POST /send" mux pattern would
// answer GET with 404, not 405. It runs before token authentication, so
// even unauthenticated requests get the correct 405/415.
func guardMethodAndContentType(next http.HandlerFunc) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		if req.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeError(w, http.StatusMethodNotAllowed, "method not allowed, use POST")
			return
		}
		mt, _, err := mime.ParseMediaType(req.Header.Get("Content-Type"))
		if err != nil || mt != "application/json" {
			writeError(w, http.StatusUnsupportedMediaType, "content type must be application/json")
			return
		}
		next(w, req)
	}
}

// limitInflight caps concurrent requests: when the semaphore is full the
// load is shed before reading bodies and authenticating.
func limitInflight(next http.HandlerFunc, sem chan struct{}) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		select {
		case sem <- struct{}{}:
			defer func() { <-sem }()
			next(w, r)
		default:
			w.Header().Set("Retry-After", "1")
			writeError(w, http.StatusServiceUnavailable, "server busy")
		}
	}
}
