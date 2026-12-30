package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
)

func TestLoadAPIToken(t *testing.T) {
	dir := t.TempDir()
	tokenFile := filepath.Join(dir, "token")

	tests := []struct {
		name    string
		env     string // "" means the env var is set to empty
		file    string
		want    string
		wantErr bool
	}{
		{name: "nothing set", env: "", want: "", wantErr: false},
		{name: "env only", env: "0123456789abcdef", want: "0123456789abcdef", wantErr: false},
		{name: "env trimmed", env: "  0123456789abcdef\n", want: "0123456789abcdef", wantErr: false},
		{name: "env whitespace only", env: "                ", wantErr: true},
		{name: "env too short", env: "short", wantErr: true},
		{name: "file with trailing newline", file: "file", want: "filetok-0123456789abcdef", wantErr: false},
		{name: "env and file agree", env: "agree-0123456789abcdef", file: "agree", want: "agree-0123456789abcdef", wantErr: false},
		{name: "env and file differ", env: "env-0123456789abcdef", file: "file2", wantErr: true},
		{name: "missing file", file: "nope", wantErr: true},
		{name: "empty file", file: "empty", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv(apiTokenEnv, tt.env)

			prev := *apiTokenFile
			*apiTokenFile = ""
			switch tt.file {
			case "file":
				*apiTokenFile = tokenFile
				if err := os.WriteFile(tokenFile, []byte("filetok-0123456789abcdef\n"), 0o600); err != nil {
					t.Fatal(err)
				}
			case "agree":
				*apiTokenFile = filepath.Join(dir, "agree")
				if err := os.WriteFile(*apiTokenFile, []byte(tt.env), 0o600); err != nil {
					t.Fatal(err)
				}
			case "file2":
				*apiTokenFile = filepath.Join(dir, "file2")
				if err := os.WriteFile(*apiTokenFile, []byte("file-0123456789abcdef"), 0o600); err != nil {
					t.Fatal(err)
				}
			case "nope":
				*apiTokenFile = filepath.Join(dir, "nope")
			case "empty":
				*apiTokenFile = filepath.Join(dir, "empty")
				if err := os.WriteFile(*apiTokenFile, nil, 0o600); err != nil {
					t.Fatal(err)
				}
			}
			defer func() { *apiTokenFile = prev }()

			got, err := loadAPIToken()
			if (err != nil) != tt.wantErr {
				t.Fatalf("loadAPIToken() error = %v, wantErr %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Fatalf("loadAPIToken() = %q, want %q", got, tt.want)
			}
		})
	}
}

func TestRequireToken(t *testing.T) {
	const token = "0123456789abcdef"

	newHandler := func() (http.HandlerFunc, *bool) {
		called := false
		next := func(w http.ResponseWriter, r *http.Request) { called = true }
		return requireToken(next, token), &called
	}

	t.Run("no header", func(t *testing.T) {
		handler, called := newHandler()
		rec := httptest.NewRecorder()
		handler(rec, httptest.NewRequest(http.MethodPost, "/send", nil))
		if rec.Code != http.StatusUnauthorized {
			t.Fatalf("expected 401, got %d", rec.Code)
		}
		if rec.Header().Get("WWW-Authenticate") == "" {
			t.Fatal("expected WWW-Authenticate header")
		}
		if *called {
			t.Fatal("next must not be called on 401")
		}
	})

	t.Run("wrong token", func(t *testing.T) {
		handler, called := newHandler()
		req := httptest.NewRequest(http.MethodPost, "/send", nil)
		req.Header.Set("Authorization", "Bearer deadbeefdeadbeef")
		rec := httptest.NewRecorder()
		handler(rec, req)
		if rec.Code != http.StatusUnauthorized || *called {
			t.Fatalf("expected 401 without next, got %d called=%v", rec.Code, *called)
		}
	})

	t.Run("lowercase scheme", func(t *testing.T) {
		handler, called := newHandler()
		req := httptest.NewRequest(http.MethodPost, "/send", nil)
		req.Header.Set("Authorization", "bearer "+token)
		rec := httptest.NewRecorder()
		handler(rec, req)
		if rec.Code != http.StatusOK || !*called {
			t.Fatalf("expected 200 with next called, got %d called=%v", rec.Code, *called)
		}
	})

	t.Run("trailing space in token", func(t *testing.T) {
		handler, called := newHandler()
		req := httptest.NewRequest(http.MethodPost, "/send", nil)
		req.Header.Set("Authorization", "Bearer "+token+" ")
		rec := httptest.NewRecorder()
		handler(rec, req)
		if rec.Code != http.StatusOK || !*called {
			t.Fatalf("expected 200 with next called, got %d called=%v", rec.Code, *called)
		}
	})

	t.Run("wrong scheme", func(t *testing.T) {
		handler, called := newHandler()
		req := httptest.NewRequest(http.MethodPost, "/send", nil)
		req.Header.Set("Authorization", "Basic "+token)
		rec := httptest.NewRecorder()
		handler(rec, req)
		if rec.Code != http.StatusUnauthorized || *called {
			t.Fatalf("expected 401 without next, got %d called=%v", rec.Code, *called)
		}
	})

	t.Run("empty token disables wrapper", func(t *testing.T) {
		called := false
		handler := requireToken(func(w http.ResponseWriter, r *http.Request) { called = true }, "")
		rec := httptest.NewRecorder()
		handler(rec, httptest.NewRequest(http.MethodPost, "/send", nil))
		if !called || rec.Code != http.StatusOK {
			t.Fatalf("expected passthrough, got %d called=%v", rec.Code, called)
		}
	})
}

// The 401 body must stay valid JSON like every other error response.
func TestUnauthorizedBody(t *testing.T) {
	handler := requireToken(func(w http.ResponseWriter, r *http.Request) {}, "0123456789abcdef")
	rec := httptest.NewRecorder()
	handler(rec, httptest.NewRequest(http.MethodPost, "/send", nil))

	var result batchResult
	if err := json.Unmarshal(rec.Body.Bytes(), &result); err != nil {
		t.Fatalf("bad JSON response: %v", err)
	}
	if result.Success {
		t.Fatal("expected success=false on 401")
	}
	if ct := rec.Header().Get("Content-Type"); ct != "application/json" {
		t.Fatalf("expected application/json, got %q", ct)
	}
}
