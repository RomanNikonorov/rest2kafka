package main

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/IBM/sarama"
)

// writeSelfSignedCA generates a throwaway self-signed CA and returns its PEM path.
func writeSelfSignedCA(t *testing.T) string {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(t.TempDir(), "ca.pem")
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestConfigureKafkaTLS(t *testing.T) {
	caFile := writeSelfSignedCA(t)

	t.Run("disabled", func(t *testing.T) {
		conf := sarama.NewConfig()
		if err := configureKafkaTLS(conf, false, ""); err != nil {
			t.Fatal(err)
		}
		if conf.Net.TLS.Enable || conf.Net.TLS.Config != nil {
			t.Fatal("expected TLS untouched when disabled")
		}
	})

	t.Run("enabled without CA", func(t *testing.T) {
		conf := sarama.NewConfig()
		if err := configureKafkaTLS(conf, true, ""); err != nil {
			t.Fatal(err)
		}
		if !conf.Net.TLS.Enable || conf.Net.TLS.Config == nil {
			t.Fatal("expected TLS enabled")
		}
		if conf.Net.TLS.Config.MinVersion < tls.VersionTLS12 {
			t.Fatalf("MinVersion = %v, want >= TLS 1.2", conf.Net.TLS.Config.MinVersion)
		}
		if conf.Net.TLS.Config.InsecureSkipVerify {
			t.Fatal("InsecureSkipVerify must stay false")
		}
	})

	t.Run("enabled with CA", func(t *testing.T) {
		conf := sarama.NewConfig()
		if err := configureKafkaTLS(conf, true, caFile); err != nil {
			t.Fatal(err)
		}
		if conf.Net.TLS.Config.RootCAs == nil {
			t.Fatal("expected RootCAs to be set")
		}
	})

	t.Run("missing CA file", func(t *testing.T) {
		conf := sarama.NewConfig()
		if err := configureKafkaTLS(conf, true, filepath.Join(t.TempDir(), "nope.pem")); err == nil {
			t.Fatal("expected error for missing CA file")
		}
	})

	t.Run("PEM without certificates", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "junk.pem")
		if err := os.WriteFile(path, []byte("not a certificate\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		conf := sarama.NewConfig()
		if err := configureKafkaTLS(conf, true, path); err == nil {
			t.Fatal("expected error for PEM without certificates")
		}
	})
}

func TestValidateTLSSettings(t *testing.T) {
	tests := []struct {
		name          string
		cert, key     string
		caFile        string
		kafkaTLS      bool
		scramSha      string
		legacy        string
		scramExplicit bool
		wantErr       bool
	}{
		{name: "defaults", scramSha: "256", wantErr: false},
		{name: "cert without key", cert: "/tmp/c.pem", scramSha: "256", wantErr: true},
		{name: "key without cert", key: "/tmp/k.pem", scramSha: "256", wantErr: true},
		{name: "cert and key together", cert: "/tmp/c.pem", key: "/tmp/k.pem", scramSha: "256", wantErr: false},
		{name: "ca file without kafka tls", caFile: "/tmp/ca.pem", scramSha: "256", wantErr: true},
		{name: "ca file with kafka tls", caFile: "/tmp/ca.pem", kafkaTLS: true, scramSha: "256", wantErr: false},
		{name: "bad scram sha", scramSha: "128", wantErr: true},
		{name: "legacy 512 alone", scramSha: "256", legacy: "512", wantErr: false},
		{name: "legacy matches explicit scram-sha", scramSha: "512", legacy: "512", scramExplicit: true, wantErr: false},
		{name: "legacy conflicts with explicit scram-sha", scramSha: "256", legacy: "512", scramExplicit: true, wantErr: true},
		{name: "bad legacy value", scramSha: "256", legacy: "128", wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := validateTLSSettings(tt.cert, tt.key, tt.caFile, tt.kafkaTLS, tt.scramSha, tt.legacy, tt.scramExplicit)
			if (err != nil) != tt.wantErr {
				t.Fatalf("validateTLSSettings() error = %v, wantErr %v", err, tt.wantErr)
			}
		})
	}
}
