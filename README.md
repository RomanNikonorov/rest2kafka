# rest2kafka

`rest2kafka` is a Go service for applications that need to publish JSON to Apache Kafka without a Kafka client. Send a batch to `/send`, specifying one topic for the whole request. Each item becomes a separate Kafka record: `key` is the record key and `message` is its raw JSON value. The optional `header` field is ignored.

## Run locally

With Go 1.27 or newer and a reachable Kafka broker, run:

```sh
REST2KAFKA_API_TOKEN=your_api_token go run . -brokers localhost:9092
```

The HTTP server listens on port 8080. `/send` requires an API token — the service refuses to start without one unless `-allow-unauthenticated` is passed; see [Authentication](#authentication). `-brokers` accepts a comma-separated list and defaults to `localhost:9092`. For Kafka SASL/SCRAM authentication, supply both a username and a password: the username via `-username` (or `REST2KAFKA_SASL_USERNAME`), the password via `REST2KAFKA_SASL_PASSWORD` or `-passwd-file` (the `-passwd` flag still works but is deprecated — it is visible in the process list). The flag `-scram-sha` selects the SCRAM hash: `256` (default) or `512`. `-bodylimit` sets the maximum request body size in bytes (default 4 MiB). See [TLS](#tls) for encrypting the HTTP and Kafka channels.

The Kafka producer is created once at startup and reused for every request. It is an idempotent producer: retries never duplicate a record, which requires Kafka 0.11 or newer. The server shuts down gracefully on SIGINT/SIGTERM.

## TLS

Both the HTTP listener and the Kafka connection can be encrypted with TLS (minimum TLS 1.2 in both directions).

**HTTP.** Pass `-tls-cert` and `-tls-key` together to serve HTTPS:

```bash
./rest2kafka -brokers=kafka:9092 -tls-cert=/certs/server.pem -tls-key=/certs/server.key
```

**Kafka.** Pass `-kafka-tls` to connect to the brokers over TLS. Certificate verification is mandatory — `InsecureSkipVerify` is never allowed. The system trust store is used by default; supply a private CA with `-kafka-ca-file`:

```bash
./rest2kafka -brokers=kafka.internal:9093 -kafka-tls -kafka-ca-file=/certs/kafka-ca.pem
```

Without TLS, SCRAM only protects the password from passive eavesdropping: an active man-in-the-middle with a forged broker can record the SCRAM dialog and crack the password offline, and all message bodies travel in cleartext. Use TLS whenever the network is not fully trusted.

The SCRAM hash is selected with `-scram-sha` (`256` or `512`). The old flag `-encription` still works as a deprecated alias and logs a warning at startup; combining it with an explicit `-scram-sha` is rejected.

## Authentication

`/send` is protected with a Bearer token. The service **refuses to start** when no token is configured, unless `-allow-unauthenticated` is passed explicitly. The token must be at least 16 characters and comes from one of:

- the `REST2KAFKA_API_TOKEN` environment variable;
- a file pointed to by `-api-token-file` (e.g. a Docker/Kubernetes secret mount; surrounding whitespace is trimmed). When both sources are set they must contain the same value.

Requests without a valid token get `401` with `WWW-Authenticate: Bearer realm="rest2kafka"`. The comparison is constant-time; the token is never logged.

```bash
export REST2KAFKA_API_TOKEN=$(openssl rand -hex 24)
./rest2kafka -brokers=kafka:9092 &
curl -X POST http://localhost:8080/send \
  -H "Authorization: Bearer $REST2KAFKA_API_TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"topic":"orders","messages":[{"key":"order-42","message":{"status":"paid"}}]}'
```

`-allow-unauthenticated` serves `/send` without any check — use it only inside an isolated network where nothing else can reach port 8080. Any web page in a browser on such a network can otherwise post to the gateway (a `text/plain` request needs no CORS preflight). Bind the listener to a specific interface with `-listen` (e.g. `-listen=127.0.0.1:8080`) to restrict access further.

## Installation

### Option 1: Using Go

Clone the repository and build from source:

```bash
git clone https://github.com/RomanNikonorov/rest2kafka.git
cd rest2kafka
go build -o rest2kafka .
```

Run the application:

```bash
# Basic usage (API token required; see Authentication)
REST2KAFKA_API_TOKEN=your_api_token ./rest2kafka -brokers=localhost:9092

# With SASL authentication (password from the environment)
REST2KAFKA_SASL_PASSWORD=your_password REST2KAFKA_API_TOKEN=your_api_token \
  ./rest2kafka -brokers=localhost:9092 -username=your_username -scram-sha=256

# With SASL authentication (password from a file, e.g. a Docker/K8s secret)
REST2KAFKA_API_TOKEN=your_api_token \
  ./rest2kafka -brokers=localhost:9092 -username=your_username -passwd-file=/run/secrets/sasl_password -scram-sha=256
```

### Option 2: Using Docker

Build the Docker image:

```bash
docker build -t rest2kafka .
```

Run the container:

```bash
# Basic usage (API token required; see Authentication)
docker run -d -p 8080:8080 \
  -e REST2KAFKA_API_TOKEN=your_api_token \
  rest2kafka -brokers=kafka-broker:9092

# With SASL authentication (SHA-256); password via environment variable
docker run -d -p 8080:8080 \
  -e REST2KAFKA_API_TOKEN=your_api_token \
  -e REST2KAFKA_SASL_PASSWORD=your_password \
  rest2kafka -brokers=kafka-broker:9092 -username=your_username -scram-sha=256

# With SASL authentication (SHA-512)
docker run -d -p 8080:8080 \
  -e REST2KAFKA_API_TOKEN=your_api_token \
  -e REST2KAFKA_SASL_PASSWORD=your_password \
  rest2kafka -brokers=kafka-broker:9092 -username=your_username -scram-sha=512
```

### Option 3: Using Docker Compose

Create a `docker-compose.yml` file:

```yaml
version: '3.8'

services:
  rest2kafka:
    build: .
    ports:
      - "8080:8080"
    command: ["-brokers=kafka:9092"]
    environment:
      REST2KAFKA_API_TOKEN: your_api_token
    depends_on:
      - kafka
    networks:
      - kafka-network

  zookeeper:
    image: confluentinc/cp-zookeeper:latest
    environment:
      ZOOKEEPER_CLIENT_PORT: 2181
      ZOOKEEPER_TICK_TIME: 2000
    networks:
      - kafka-network

  kafka:
    image: confluentinc/cp-kafka:latest
    depends_on:
      - zookeeper
    ports:
      - "9092:9092"
    environment:
      KAFKA_BROKER_ID: 1
      KAFKA_ZOOKEEPER_CONNECT: zookeeper:2181
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://kafka:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
    networks:
      - kafka-network

networks:
  kafka-network:
    driver: bridge
```

Run with Docker Compose:

```bash
docker-compose up -d
```

For SASL authentication with Docker Compose, pass the username in the command and the password via the environment:

```yaml
services:
  rest2kafka:
    build: .
    ports:
      - "8080:8080"
    command:
      - "-brokers=kafka:9092"
      - "-username=your_username"
      - "-scram-sha=256"
    environment:
      REST2KAFKA_API_TOKEN: your_api_token
      REST2KAFKA_SASL_PASSWORD: your_password
    depends_on:
      - kafka
    networks:
      - kafka-network
```

## Published image

Every push to `master` builds the image and publishes it to Docker Hub as
`docker.io/romannikonorov/rest2kafka`, with the version's third digit
incremented on each build (`1.0.4`, `1.0.5`, …). Images are built for
`linux/amd64` and `linux/arm64` and carry a provenance attestation.
Each release is tagged with the full version plus the `1.0`, `1` and
`latest` aliases:

```bash
docker pull docker.io/romannikonorov/rest2kafka:1.0.4
docker pull docker.io/romannikonorov/rest2kafka:1.0
docker pull docker.io/romannikonorov/rest2kafka:latest
```

The CI workflow needs two repository secrets: `DOCKERHUB_USERNAME` and
`DOCKERHUB_TOKEN` (a Docker Hub access token with Read/Write scope, not
the account password).

The version is baked into the binary; check it without a Kafka broker:

```bash
docker run --rm docker.io/romannikonorov/rest2kafka:1.0.4 -version
# rest2kafka 1.0.4
```

## Configuration

The application accepts the following command-line flags:

- `-brokers`: Comma-separated list of Kafka broker addresses (default: `localhost:9092`)
- `-username`: SASL username (optional, required for SASL authentication); can also be set via `REST2KAFKA_SASL_USERNAME`
- `-passwd`: SASL password (optional, required for SASL authentication). **Deprecated** — the value is visible in the process list (`ps aux`, `docker inspect`); use `REST2KAFKA_SASL_PASSWORD` or `-passwd-file` instead. If the flag is used, a warning is logged at startup.
- `-passwd-file`: path to a file containing the SASL password (alternative to `REST2KAFKA_SASL_PASSWORD`, e.g. a Docker/Kubernetes secret mount)

  Password sources are checked in order: `-passwd-file`, then `REST2KAFKA_SASL_PASSWORD`, then the deprecated `-passwd` flag. A configured but unreadable or empty file is a startup error — the service never silently falls back to another source.

  Both username and password must be supplied together: exactly one of them makes the service refuse to start (`SASL credentials incomplete`) instead of silently connecting without authentication.
- `-encription`: **Deprecated alias** for `-scram-sha`; kept for compatibility, logs a warning
- `-scram-sha`: SCRAM hash for SASL — `256` (SHA-256, default) or `512` (SHA-512)
- `-kafka-tls`: enable TLS to the Kafka brokers (certificate verification is mandatory)
- `-kafka-ca-file`: PEM file with CA certificate(s) for Kafka TLS; system roots are used when empty. Requires `-kafka-tls`
- `-tls-cert`: TLS certificate for the HTTP listener; enables HTTPS, must be set together with `-tls-key`
- `-tls-key`: TLS key for the HTTP listener
- `-listen`: HTTP listen address (default: `:8080`); bind to a specific interface to restrict access
- `-api-token-file`: path to a file with the API token for `/send` (alternative to `REST2KAFKA_API_TOKEN`); see [Authentication](#authentication)
- `-allow-unauthenticated`: serve `/send` without a token; only for an isolated network. Without a token and without this flag the service refuses to start
- `-send-timeout`: max time to wait for Kafka acks before responding `504` (default: 30s); must be positive
- `-max-inflight`: max concurrent `/send` requests; excess requests get `503` with `Retry-After: 1` (default: 64); must be positive
- `-bodylimit`: Maximum request body size in bytes; must be greater than 0 (default: 4 MiB). Note: the request body is read under a fixed 30s server read deadline, so very large bodies on slow links can be cut off mid-upload
- `-max-messages-per-request`: max number of messages in one request (default: 1000); must be positive. Excess requests get `400` before any contact with Kafka
- `-max-key-bytes`: max message key size in bytes (default: 4096); must be positive. Excess requests get `400`
- `-allowed-topics`: comma-separated list of topics clients may publish to (e.g. `-allowed-topics=orders,events`); requests to any other topic get `403` without revealing the list. Empty means any valid topic. Every entry must itself be a valid topic name, otherwise the service refuses to start
- A single message (the `message` field) is limited to 1 MiB — the same limit as the Kafka producer setting; excess requests get `400`
- `-version`: Print the version and exit

## Usage

Send messages to Kafka through the REST API:

```bash
# Send a single message (token via REST2KAFKA_API_TOKEN, see Authentication)
curl -X POST http://localhost:8080/send \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "my-topic",
    "messages": [
      {
        "message": {"text": "Hello Kafka!"},
        "header": "optional-header",
        "key": "message-key"
      }
    ]
  }'

# Send multiple messages
curl -X POST http://localhost:8080/send \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "topic": "my-topic",
    "messages": [
      {
        "message": {"text": "First message"},
        "key": "key1"
      },
      {
        "message": {"text": "Second message"},
        "key": "key2"
      }
    ]
  }'
```

The root endpoint `GET /` answers `{"status":"ok"}` for health checks; other methods on `/` get `405`, foreign paths get `404`.

## Publish a batch

```sh
curl http://localhost:8080/send \
  -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' \
  -d '{"topic":"orders","messages":[{"key":"order-42","message":{"status":"paid"}}]}'
```

Responses are JSON: `{"sent": N, "failed": M, "errors": [...], "success": bool}`. Entries in `errors` are stable public messages (e.g. `invalid JSON body`, `send failed: 1 of 2 messages rejected (not authorized: 1)`); internal details — broker IDs, ACL texts, Go type names — are only written to the server log.

- `200` — the batch was processed; check `success`/`sent`/`failed` in the body for partial failures.
- `400` — malformed JSON, data after the JSON object, an empty `messages` batch, or an invalid topic.
- `401` — missing or wrong `Authorization: Bearer` token on `/send`.
- `403` — topic outside the `-allowed-topics` allowlist.
- `404` — any other path.
- `405` — method other than `POST` on `/send` (response carries `Allow: POST`), or other than `GET`/`HEAD` on `/` (response carries `Allow: GET, HEAD`).
- `413` — request body larger than `-bodylimit`.
- `415` — `Content-Type` other than `application/json` on `/send` (a `charset` parameter is allowed).
- `503` — more than `-max-inflight` concurrent requests; retry after the `Retry-After` interval.
- `504` — Kafka did not ack within `-send-timeout`; **delivery status is unknown** — the batch may still be delivered after the response (at-least-once).

## Logging

Every request produces one `http_request` JSON line in stderr: method, path, status, response size in bytes, duration in milliseconds, remote IP, topic, message count and sent/failed counts — rejected requests (401, 403, 404, 405, 415, 503) included. A failed delivery additionally produces one `send_failed` line carrying the full internal error (server-side only). Responses with status 500 or above are logged at `WARN` level. Request bodies, message keys, the `Authorization` header and query strings are never logged.
