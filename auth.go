package main

import (
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strings"
)

const (
	apiTokenEnv = "REST2KAFKA_API_TOKEN"
	minTokenLen = 16
)

// loadAPIToken resolves the API token: environment variable, optional file
// (the two must agree when both are set), or nothing when unauthenticated
// mode is requested explicitly. Surrounding whitespace is trimmed from
// every source so an accidental trailing newline/space cannot make a valid
// token unusable.
func loadAPIToken() (string, error) {
	envRaw := os.Getenv(apiTokenEnv)
	token := strings.TrimSpace(envRaw)
	if token == "" && envRaw != "" {
		// A set-but-blank env var is a misconfiguration, not "unset":
		// mirror the empty-file rule instead of silently opening /send.
		return "", fmt.Errorf("%s is set but contains only whitespace", apiTokenEnv)
	}
	if *apiTokenFile != "" {
		fileToken, err := readAPITokenFile(*apiTokenFile)
		if err != nil {
			return "", err
		}
		if token != "" && token != fileToken {
			return "", fmt.Errorf("%s and -api-token-file contain different values", apiTokenEnv)
		}
		if fileToken != "" {
			token = fileToken
		}
	}
	if token == "" {
		return "", nil
	}
	if len(token) < minTokenLen {
		return "", fmt.Errorf("API token is too short: at least %d characters required", minTokenLen)
	}
	return token, nil
}

func readAPITokenFile(path string) (string, error) {
	b, err := os.ReadFile(path) // #nosec G304 -- путь задаёт оператор флагом
	if err != nil {
		return "", fmt.Errorf("read API token file: %w", err)
	}
	token := strings.TrimSpace(string(b))
	if token == "" {
		return "", fmt.Errorf("API token file %q is empty", path)
	}
	return token, nil
}

// requireToken wraps a handler with Bearer-token authentication. The
// comparison is constant-time over SHA-256 digests so response timing does
// not leak the token. An empty token disables the wrapper.
func requireToken(next http.HandlerFunc, token string) http.HandlerFunc {
	if token == "" {
		return next
	}
	return func(w http.ResponseWriter, r *http.Request) {
		scheme, value, found := strings.Cut(r.Header.Get("Authorization"), " ")
		if !found || !strings.EqualFold(scheme, "Bearer") {
			unauthorized(w)
			return
		}
		got, want := sha256Sum(strings.TrimSpace(value)), sha256Sum(token)
		if subtle.ConstantTimeCompare(got[:], want[:]) != 1 {
			unauthorized(w)
			return
		}
		next(w, r)
	}
}

func sha256Sum(s string) [32]byte {
	return sha256.Sum256([]byte(s))
}

func unauthorized(w http.ResponseWriter) {
	w.Header().Set("WWW-Authenticate", `Bearer realm="rest2kafka"`)
	writeError(w, http.StatusUnauthorized, errors.New("unauthorized"))
}
