package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/IBM/sarama"
)

const defaultBodyLimit = 4 * 1024 * 1024 // 4 MiB

// validateBodyLimit rejects non-positive limits at startup: http.MaxBytesReader
// treats n <= 0 as a zero limit, so every request with a body would get 413.
func validateBodyLimit(n int) error {
	if n <= 0 {
		return fmt.Errorf("bodylimit must be positive, got %d", n)
	}
	return nil
}

// validateLimits rejects non-positive send-timeout / max-inflight values at
// startup; both are used as deadlines and semaphore sizes.
func validateLimits(sendTimeout time.Duration, maxInflight int) error {
	if sendTimeout <= 0 {
		return fmt.Errorf("send-timeout must be positive, got %v", sendTimeout)
	}
	if maxInflight <= 0 {
		return fmt.Errorf("max-inflight must be positive, got %d", maxInflight)
	}
	return nil
}

// newHTTPServer builds the listener with explicit timeouts: a client
// dribbling a body or idling on a connection must not hold a goroutine
// forever (CWE-400). WriteTimeout is measured from the end of the request
// header, so it must cover the whole body read (ReadTimeout) plus the
// handler's send deadline plus room to write the response — otherwise a
// 504 would never reach the socket.
func newHTTPServer(addr string, handler http.Handler, sendTimeout time.Duration) *http.Server {
	const readTimeout = 30 * time.Second // bounded by bodylimit; slow bodies are cut off
	return &http.Server{
		Addr:              addr,
		Handler:           handler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       readTimeout,
		WriteTimeout:      readTimeout + sendTimeout + 30*time.Second,
		IdleTimeout:       120 * time.Second,
	}
}

// version is set at build time via -ldflags "-X main.version=<version>"
// (Dockerfile ARG VERSION, default "dev" for local builds).
var version = "dev"

// saslUsername and saslPassword hold the resolved SASL credentials (flag,
// environment variable or file); main fills them in right after flag parsing.
var saslUsername, saslPassword string

// scramHash is the effective SCRAM hash, resolved from -scram-sha (or the
// deprecated -encription alias) in main; newProducerConfig reads it.
var scramHash string

var (
	userName             = flag.String("username", "", "The SASL username")
	passwd               = flag.String("passwd", "", "Deprecated: visible in the process list; use REST2KAFKA_SASL_PASSWORD or -passwd-file")
	passwdFile           = flag.String("passwd-file", "", "Path to a file with the SASL password (alternative to REST2KAFKA_SASL_PASSWORD)")
	brokers              = flag.String("brokers", "localhost:9092", "The Kafka brokers to connect to, as a comma separated list")
	scramSha             = flag.String("scram-sha", "256", "SCRAM hash for SASL: 256 or 512")
	encription           = flag.String("encription", "", "Deprecated alias for -scram-sha")
	kafkaTLS             = flag.Bool("kafka-tls", false, "Enable TLS to Kafka brokers (certificate verification is mandatory)")
	kafkaCAFile          = flag.String("kafka-ca-file", "", "PEM file with CA certificate(s) for Kafka TLS; system roots if empty")
	tlsCert              = flag.String("tls-cert", "", "TLS certificate for the HTTP listener (enables HTTPS; requires -tls-key)")
	tlsKey               = flag.String("tls-key", "", "TLS key for the HTTP listener (requires -tls-cert)")
	bodyLimit            = flag.Int("bodylimit", defaultBodyLimit, "Max request body size in bytes")
	maxMessages          = flag.Int("max-messages-per-request", 1000, "Max messages per request")
	maxKeyBytes          = flag.Int("max-key-bytes", 4096, "Max key size in bytes")
	allowedTopics        = flag.String("allowed-topics", "", "Comma-separated list of topics clients may publish to; empty means any valid topic")
	listen               = flag.String("listen", ":8080", "HTTP listen address")
	apiTokenFile         = flag.String("api-token-file", "", "Path to a file with the API token (alternative to REST2KAFKA_API_TOKEN)")
	allowUnauthenticated = flag.Bool("allow-unauthenticated", false, "Serve /send without an API token; only for an isolated network")
	sendTimeout          = flag.Duration("send-timeout", 30*time.Second, "Max time to wait for Kafka acks before responding 504")
	maxInflight          = flag.Int("max-inflight", 64, "Max concurrent /send requests")
	showVersion          = flag.Bool("version", false, "Print version and exit")
)

// newProducerConfig builds the shared sarama configuration for the producer.
func newProducerConfig() (*sarama.Config, error) {
	conf := sarama.NewConfig()
	conf.Producer.Retry.Max = 3
	conf.Producer.RequiredAcks = sarama.WaitForAll
	conf.Producer.Return.Successes = true
	conf.Producer.Partitioner = sarama.NewHashPartitioner
	conf.Producer.MaxMessageBytes = maxMessageBytes
	// Idempotent producer: retries never duplicate a record. Sarama requires
	// Kafka >= 0.11, Retry.Max >= 1, RequiredAcks = WaitForAll and
	// Net.MaxOpenRequests == 1 (default is 5).
	conf.Producer.Idempotent = true
	conf.Net.MaxOpenRequests = 1
	// Explicit network timeouts instead of sarama's silent 30s defaults.
	conf.Net.DialTimeout = 10 * time.Second
	conf.Net.ReadTimeout = 30 * time.Second
	conf.Net.WriteTimeout = 10 * time.Second
	// SyncProducer must flush each batch immediately. If any of the three
	// Flush settings is non-zero, sarama batches until the limit or the
	// Frequency timer is hit and SendMessages blocks for the whole period.
	conf.Producer.Flush.Frequency = 0
	conf.Producer.Flush.Bytes = 0
	conf.Producer.Flush.MaxMessages = 0
	conf.ClientID = "rest2kafka"

	switch scramHash {
	case "256":
		conf.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA256
		conf.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
			return &XDGSCRAMClient{HashGeneratorFcn: SHA256}
		}
	case "512":
		conf.Net.SASL.Mechanism = sarama.SASLTypeSCRAMSHA512
		conf.Net.SASL.SCRAMClientGeneratorFunc = func() sarama.SCRAMClient {
			return &XDGSCRAMClient{HashGeneratorFcn: SHA512}
		}
	}
	if err := configureKafkaTLS(conf, *kafkaTLS, *kafkaCAFile); err != nil {
		return nil, err
	}
	return conf, nil
}

// configureSASL enables SASL/SCRAM only when both credentials are present.
// Exactly one of them is a configuration error: never fail open.
func configureSASL(conf *sarama.Config, user, pass string) error {
	if user == "" && pass == "" {
		return nil
	}
	if user == "" || pass == "" {
		return errors.New("SASL credentials incomplete: provide both username and password, or neither")
	}
	conf.Net.SASL.Enable = true
	conf.Net.SASL.Handshake = true
	conf.Net.SASL.User = user
	conf.Net.SASL.Password = pass
	return nil
}

// newSyncProducer builds and connects a shared, long-lived producer.
// sarama.NewSyncProducer returns a producer that also implements
// SyncProducerContext (send deadlines via SendMessagesContext).
func newSyncProducer() (sarama.SyncProducerContext, error) {
	conf, err := newProducerConfig()
	if err != nil {
		return nil, fmt.Errorf("producer config: %w", err)
	}
	if err := configureSASL(conf, saslUsername, saslPassword); err != nil {
		return nil, fmt.Errorf("sasl: %w", err)
	}
	producer, err := sarama.NewSyncProducer(strings.Split(*brokers, ","), conf)
	if err != nil {
		return nil, err
	}
	sp, ok := producer.(sarama.SyncProducerContext)
	if !ok {
		producer.Close()
		return nil, errors.New("sarama producer does not support SendMessagesContext")
	}
	return sp, nil
}

// requestHandler serves POST /send against an injected producer. Method and
// content type are enforced by guardMethodAndContentType before this runs.
func requestHandler(producer sarama.SyncProducerContext) http.HandlerFunc {
	return func(w http.ResponseWriter, req *http.Request) {
		req.Body = http.MaxBytesReader(w, req.Body, int64(*bodyLimit))

		var decodedMessage RequestStructure
		dec := json.NewDecoder(req.Body)
		if err := dec.Decode(&decodedMessage); err != nil {
			// Only the public message reaches the client; the raw decode
			// error (Go type names, struct fields) goes to the log.
			log.Printf("bad request: %v", err)
			var maxErr *http.MaxBytesError
			if errors.As(err, &maxErr) {
				// The audit wrapper breaks net/http's internal
				// requestTooLarge() hook (unexported method, matched by
				// package), so the server would reuse the connection with
				// an unread body left. Ask for close explicitly: the server
				// honours a handler-set Connection: close and skips draining
				// the body before closing.
				w.Header().Set("Connection", "close")
				writeError(w, http.StatusRequestEntityTooLarge, "request body too large")
			} else {
				writeError(w, http.StatusBadRequest, "invalid JSON body")
			}
			return
		}
		// Strict JSON: nothing but whitespace may follow the object, and an
		// empty batch is an integration error, not a success. Unknown fields
		// stay ignored (the README promises that), so DisallowUnknownFields
		// is deliberately not set.
		if dec.More() {
			writeError(w, http.StatusBadRequest, "unexpected data after JSON object")
			return
		}
		if len(decodedMessage.Messages) == 0 {
			writeError(w, http.StatusBadRequest, "messages must not be empty")
			return
		}
		// Record the attempt for the audit log; nil when the handler runs
		// outside withAudit (tests call it directly).
		if e := auditFrom(req.Context()); e != nil {
			e.Topic = decodedMessage.Topic
			e.Messages = len(decodedMessage.Messages)
		}
		if err := validateTopic(decodedMessage.Topic); err != nil {
			// Topic errors describe the client's own input; safe to echo.
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}
		if len(topicAllowlist) > 0 {
			if _, ok := topicAllowlist[decodedMessage.Topic]; !ok {
				// The allowlist itself is never revealed in the response.
				writeError(w, http.StatusForbidden, "topic not allowed")
				return
			}
		}
		if err := validateBatch(decodedMessage.Messages); err != nil {
			// Batch-limit messages are public: index and limit only.
			writeError(w, http.StatusBadRequest, err.Error())
			return
		}

		msgs := prepareMessages(&decodedMessage.Messages, decodedMessage.Topic)
		if err := sendWithDeadline(producer, msgs, *sendTimeout); err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				// The send deadline fired: delivery status is unknown, the
				// batch may still be delivered after this response, so the
				// audit entry keeps sent/failed at 0.
				log.Printf("send timeout topic=%q messages=%d", decodedMessage.Topic, len(msgs))
				writeJSON(w, http.StatusGatewayTimeout, batchResult{
					Success: false,
					Errors:  []string{errSendTimeout},
				})
				return
			}
			res := newResult()
			appendSendResult(res, msgs, err)
			if e := auditFrom(req.Context()); e != nil {
				e.Sent, e.Failed = res.Sent, res.Failed
			}
			// Full internal error stays server-side; the client got the
			// aggregated public message.
			auditLog.Warn("send_failed", "topic", decodedMessage.Topic, "total", len(msgs), "detail", err.Error())
			writeJSON(w, http.StatusOK, res)
			return
		}
		if e := auditFrom(req.Context()); e != nil {
			e.Sent = len(msgs)
		}
		writeJSON(w, http.StatusOK, batchResult{
			Sent:    len(msgs),
			Failed:  0,
			Success: true,
		})
	}
}

// writeError answers with a stable public message. Internal error details
// (Go type names, broker IDs, ACL texts) belong to the server log, never to
// the response (CWE-209).
func writeError(w http.ResponseWriter, code int, public string) {
	writeJSON(w, code, batchResult{
		Success: false,
		Errors:  []string{public},
	})
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	// Every response is JSON, including errors written before the handler
	// runs (401, 503, 404); without this Go sniffs the body as text/plain.
	w.Header().Set("Content-Type", "application/json")
	if code != 0 {
		w.WriteHeader(code)
	}
	if v == nil {
		return
	}
	if err := json.NewEncoder(w).Encode(v); err != nil {
		log.Printf("failed to encode response: %v", err)
	}
}

// serveIndex is the root endpoint: a minimal status answer for health
// checks. Other methods and foreign paths are rejected without echoing the
// path back.
func serveIndex(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path != "/" {
		writeError(w, http.StatusNotFound, "not found")
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		w.Header().Set("Allow", "GET, HEAD")
		writeError(w, http.StatusMethodNotAllowed, "method not allowed")
		return
	}
	if r.Method == http.MethodHead {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		return
	}
	writeJSON(w, http.StatusOK, statusResponse{Status: "ok"})
}

func main() {
	flag.Parse()
	if *showVersion {
		fmt.Println("rest2kafka", version)
		os.Exit(0)
	}
	if *passwd != "" {
		log.Printf("WARNING: -passwd is visible in the process list; use %s or -passwd-file", saslPasswordEnv)
	}
	saslUsername = firstNonEmpty(os.Getenv(saslUsernameEnv), *userName)
	var err error
	saslPassword, err = resolveSecret(*passwd, saslPasswordEnv, *passwdFile)
	if err != nil {
		log.Fatalf("invalid SASL password: %v", err)
	}
	scramExplicit := false
	flag.Visit(func(f *flag.Flag) {
		if f.Name == "scram-sha" {
			scramExplicit = true
		}
	})
	if err := validateTLSSettings(*tlsCert, *tlsKey, *kafkaCAFile, *kafkaTLS, *scramSha, *encription, scramExplicit); err != nil {
		log.Fatalf("invalid TLS/SCRAM settings: %v", err)
	}
	if err := validateBodyLimit(*bodyLimit); err != nil {
		log.Fatalf("invalid flags: %v", err)
	}
	if err := validateBatchLimits(*maxMessages, *maxKeyBytes); err != nil {
		log.Fatalf("invalid flags: %v", err)
	}
	topicAllowlist, err = parseTopicAllowlist(*allowedTopics)
	if err != nil {
		log.Fatalf("invalid allowed-topics: %v", err)
	}
	if err := validateLimits(*sendTimeout, *maxInflight); err != nil {
		log.Fatalf("invalid flags: %v", err)
	}
	token, err := loadAPIToken()
	if err != nil {
		log.Fatalf("invalid API token: %v", err)
	}
	if token == "" && !*allowUnauthenticated {
		log.Fatalf("refusing to start: /send has no authentication; set %s or -api-token-file, or pass -allow-unauthenticated for an isolated network", apiTokenEnv)
	}
	if token == "" {
		log.Printf("WARNING: /send is unauthenticated, use only inside an isolated network")
	}
	if *encription != "" {
		log.Printf("WARNING: -encription is deprecated, use -scram-sha")
		scramHash = *encription
	} else {
		scramHash = *scramSha
	}
	fmt.Printf("Working with brokers %s\n", *brokers)

	producer, err := newSyncProducer()
	if err != nil {
		log.Fatalf("failed to create kafka producer: %v", err)
	}
	defer producer.Close()

	router := http.NewServeMux()
	send := requestHandler(producer)
	if token != "" {
		send = requireToken(send, token)
	}
	// Guard outside authentication: a wrong method/type is rejected with
	// 405/415 even without a token.
	send = guardMethodAndContentType(send)
	// Shed load before reading bodies and authenticating.
	router.Handle("/send", limitInflight(send, make(chan struct{}, *maxInflight)))
	router.HandleFunc("/", serveIndex)

	// Defensive headers on the outside, audit inside: every response,
	// including 401, 403, 404, 405, 415 and 503 rejections, is audited.
	tlsOn := *tlsCert != ""
	server := newHTTPServer(*listen, withSecurityHeaders(tlsOn, withAudit(router)), *sendTimeout)
	if *tlsCert != "" {
		server.TLSConfig = &tls.Config{MinVersion: tls.VersionTLS12}
	}

	go func() {
		if err := listenAndServe(server, *tlsCert, *tlsKey); err != nil && err != http.ErrServerClosed {
			log.Printf("HTTP server error: %v", err)
		}
	}()

	stop := make(chan os.Signal, 1)
	signal.Notify(stop, syscall.SIGINT, syscall.SIGTERM)
	<-stop
	log.Println("received shutdown signal")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := server.Shutdown(ctx); err != nil {
		log.Printf("HTTP shutdown error: %v", err)
	}
	log.Println("kafka producer closed, done")
}
