package main

import (
	"fmt"
	"os"
	"strings"
)

const (
	saslPasswordEnv = "REST2KAFKA_SASL_PASSWORD"
	saslUsernameEnv = "REST2KAFKA_SASL_USERNAME"
)

// resolveSecret picks a secret by precedence: file, then env, then legacy flag.
func resolveSecret(flagVal, envKey, file string) (string, error) {
	if file != "" {
		return readSecretFile(file)
	}
	if v := os.Getenv(envKey); v != "" {
		return v, nil
	}
	return flagVal, nil
}

func readSecretFile(path string) (string, error) {
	b, err := os.ReadFile(path) // #nosec G304 -- путь задаёт оператор флагом
	if err != nil {
		return "", fmt.Errorf("read secret file: %w", err)
	}
	s := strings.TrimSpace(string(b))
	if s == "" {
		return "", fmt.Errorf("secret file %q is empty", path)
	}
	return s, nil
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}
