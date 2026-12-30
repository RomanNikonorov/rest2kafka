package main

import (
	"errors"
	"net/http"
)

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
			writeError(w, http.StatusServiceUnavailable, errors.New("server busy"))
		}
	}
}
