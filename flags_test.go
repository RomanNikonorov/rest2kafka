package main

import (
	"net/http"
	"testing"
	"time"
)

func TestValidateBodyLimit(t *testing.T) {
	tests := []struct {
		name    string
		n       int
		wantErr bool
	}{
		{name: "negative", n: -1, wantErr: true},
		{name: "zero", n: 0, wantErr: true},
		{name: "one", n: 1, wantErr: false},
		{name: "default", n: defaultBodyLimit, wantErr: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateBodyLimit(tt.n)
			if (err != nil) != tt.wantErr {
				t.Fatalf("validateBodyLimit(%d) error = %v, wantErr %v", tt.n, err, tt.wantErr)
			}
		})
	}
}

func TestValidateLimits(t *testing.T) {
	if err := validateLimits(30*time.Second, 64); err != nil {
		t.Fatalf("valid limits rejected: %v", err)
	}
	for _, tt := range []struct {
		name        string
		sendTimeout time.Duration
		maxInflight int
	}{
		{name: "zero send-timeout", sendTimeout: 0, maxInflight: 64},
		{name: "negative send-timeout", sendTimeout: -time.Second, maxInflight: 64},
		{name: "zero max-inflight", sendTimeout: 30 * time.Second, maxInflight: 0},
		{name: "negative max-inflight", sendTimeout: 30 * time.Second, maxInflight: -1},
	} {
		t.Run(tt.name, func(t *testing.T) {
			if err := validateLimits(tt.sendTimeout, tt.maxInflight); err == nil {
				t.Fatal("expected error")
			}
		})
	}
}

func TestNewHTTPServerTimeouts(t *testing.T) {
	srv := newHTTPServer(":0", http.NewServeMux(), 30*time.Second)
	if srv.ReadHeaderTimeout == 0 || srv.ReadTimeout == 0 || srv.WriteTimeout == 0 || srv.IdleTimeout == 0 {
		t.Fatal("all four server timeouts must be non-zero")
	}
	// WriteTimeout is measured from the end of the request header: it must
	// outlive a full body read plus the whole send deadline, otherwise a
	// 504 response never reaches the socket.
	for _, sendTimeout := range []time.Duration{1 * time.Second, 30 * time.Second, 120 * time.Second} {
		srv := newHTTPServer(":0", http.NewServeMux(), sendTimeout)
		if srv.WriteTimeout < srv.ReadTimeout+sendTimeout {
			t.Fatalf("send-timeout=%v: WriteTimeout %v < ReadTimeout+send-timeout", sendTimeout, srv.WriteTimeout)
		}
	}
}
