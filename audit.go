package main

import (
	"context"
	"log/slog"
	"net"
	"net/http"
	"os"
	"time"
)

// auditEntry carries the per-request audit fields the handler fills in; the
// middleware emits exactly one structured line after the response is written.
type auditEntry struct {
	Topic          string
	Messages, Sent int
	Failed         int
}

type auditKey struct{}

// auditLog writes audit records as JSON to stderr.
var auditLog = slog.New(slog.NewJSONHandler(os.Stderr, nil))

// withAudit wraps a handler with request auditing. It is the outermost
// wrapper so rejected requests (401, 403, 404, 405, 415, 503) are audited
// too. Bodies, keys, headers and the query string are never logged.
func withAudit(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		rec := &statusRecorder{ResponseWriter: w, status: http.StatusOK}
		start := time.Now()
		e := &auditEntry{}
		ctx := context.WithValue(r.Context(), auditKey{}, e)
		next.ServeHTTP(rec, r.WithContext(ctx))

		attrs := []any{
			"method", r.Method,
			"path", r.URL.Path,
			"status", rec.status,
			"bytes", rec.bytes,
			"duration_ms", time.Since(start).Milliseconds(),
			"remote", remoteIP(r),
			"topic", e.Topic,
			"messages", e.Messages,
			"sent", e.Sent,
			"failed", e.Failed,
		}
		if rec.status >= http.StatusInternalServerError {
			auditLog.Warn("http_request", attrs...)
		} else {
			auditLog.Info("http_request", attrs...)
		}
	})
}

// statusRecorder records the response status and body size for auditing.
type statusRecorder struct {
	http.ResponseWriter
	status int
	bytes  int
}

func (r *statusRecorder) WriteHeader(code int) {
	r.status = code
	r.ResponseWriter.WriteHeader(code)
}

func (r *statusRecorder) Write(b []byte) (int, error) {
	n, err := r.ResponseWriter.Write(b)
	r.bytes += n
	return n, err
}

// auditFrom returns the audit entry stored in the request context, or nil
// when the request did not pass through withAudit (tests call handlers
// directly), so every use must nil-check.
func auditFrom(ctx context.Context) *auditEntry {
	e, _ := ctx.Value(auditKey{}).(*auditEntry)
	return e
}

// remoteIP extracts the client address from RemoteAddr, falling back to the
// raw value when it is not in host:port form.
func remoteIP(r *http.Request) string {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return r.RemoteAddr
	}
	return host
}
