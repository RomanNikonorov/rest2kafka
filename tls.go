package main

import (
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"net/http"
	"os"

	"github.com/IBM/sarama"
)

// configureKafkaTLS enables TLS to the Kafka brokers. Certificate
// verification is mandatory: InsecureSkipVerify is never allowed.
func configureKafkaTLS(conf *sarama.Config, enabled bool, caFile string) error {
	if !enabled {
		return nil
	}
	tc := &tls.Config{MinVersion: tls.VersionTLS12}
	if caFile != "" {
		pemData, err := os.ReadFile(caFile) // #nosec G304 -- путь задаёт оператор флагом
		if err != nil {
			return fmt.Errorf("read CA file: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemData) {
			return fmt.Errorf("CA file %q contains no PEM certificates", caFile)
		}
		tc.RootCAs = pool
	}
	conf.Net.TLS.Enable = true
	conf.Net.TLS.Config = tc
	return nil
}

// validateTLSSettings checks the TLS/SCRAM flag combinations at startup.
// scramSha is the raw -scram-sha value; legacy is the deprecated
// -encription value; scramExplicit reports whether -scram-sha was set
// on the command line (flag.Visit in main).
func validateTLSSettings(cert, key, caFile string, kafkaTLS bool, scramSha, legacy string, scramExplicit bool) error {
	if (cert == "") != (key == "") {
		return errors.New("-tls-cert and -tls-key must be set together")
	}
	if caFile != "" && !kafkaTLS {
		return errors.New("-kafka-ca-file requires -kafka-tls")
	}
	if scramSha != "256" && scramSha != "512" {
		return fmt.Errorf("-scram-sha must be 256 or 512, got %q", scramSha)
	}
	if legacy != "" {
		if legacy != "256" && legacy != "512" {
			return fmt.Errorf("-encription must be 256 or 512, got %q", legacy)
		}
		if scramExplicit && legacy != scramSha {
			return fmt.Errorf("-encription=%q conflicts with explicit -scram-sha=%q", legacy, scramSha)
		}
	}
	return nil
}

// listenAndServe starts the server with TLS when a certificate is configured.
func listenAndServe(server *http.Server, cert, key string) error {
	if cert != "" {
		return server.ListenAndServeTLS(cert, key)
	}
	return server.ListenAndServe()
}
