package main

import (
	"os"
	"path/filepath"
	"testing"
)

func TestResolveSecret(t *testing.T) {
	dir := t.TempDir()
	secretFile := filepath.Join(dir, "password")
	if err := os.WriteFile(secretFile, []byte("file-pass\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	emptyFile := filepath.Join(dir, "empty")
	if err := os.WriteFile(emptyFile, nil, 0o600); err != nil {
		t.Fatal(err)
	}

	const envKey = "REST2KAFKA_TEST_SECRET"

	tests := []struct {
		name    string
		flagVal string
		envVal  string // "" means the env var is not set
		file    string
		want    string
		wantErr bool
	}{
		{name: "nothing set", want: "", wantErr: false},
		{name: "flag only", flagVal: "flag-pass", want: "flag-pass"},
		{name: "env only", envVal: "env-pass", want: "env-pass"},
		{name: "env wins over flag", flagVal: "flag-pass", envVal: "env-pass", want: "env-pass"},
		{name: "file wins over env", flagVal: "flag-pass", envVal: "env-pass", file: secretFile, want: "file-pass"},
		{name: "file wins over flag", flagVal: "flag-pass", file: secretFile, want: "file-pass"},
		{name: "missing file", file: filepath.Join(dir, "nope"), wantErr: true},
		{name: "empty file", file: emptyFile, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.envVal != "" {
				t.Setenv(envKey, tt.envVal)
			}
			got, err := resolveSecret(tt.flagVal, envKey, tt.file)
			if (err != nil) != tt.wantErr {
				t.Fatalf("resolveSecret() error = %v, wantErr %v", err, tt.wantErr)
			}
			if got != tt.want {
				t.Fatalf("resolveSecret() = %q, want %q", got, tt.want)
			}
		})
	}
}
