# rest2kafka

`rest2kafka` is a Go service for applications that need to publish JSON to Apache Kafka without a Kafka client. Send a batch to `/send`, specifying one topic for the whole request. Each item becomes a separate Kafka record: `key` is the record key and `message` is its raw JSON value. The optional `header` field is ignored.

## Run locally

With Go 1.22.5 or newer and a reachable Kafka broker, run:

```sh
go run . -brokers localhost:9092
```

The HTTP server listens on port 8080. `-brokers` accepts a comma-separated list and defaults to `localhost:9092`. For Kafka SASL/SCRAM authentication, supply both `-username` and `-passwd`. The flag `-encription` (spelled this way in the CLI) selects the SCRAM hash: `256` (default) or `512`. `-bodylimit` sets the maximum request body size in bytes (default 4 MiB).

The Kafka producer is created once at startup and reused for every request. The server shuts down gracefully on SIGINT/SIGTERM.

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
# Basic usage (without SASL authentication)
./rest2kafka -brokers=localhost:9092

# With SASL authentication
./rest2kafka -brokers=localhost:9092 -username=your_username -passwd=your_password -encription=256
```

### Option 2: Using Docker

Build the Docker image:

```bash
docker build -t rest2kafka .
```

Run the container:

```bash
# Basic usage (without SASL authentication)
docker run -d -p 8080:8080 rest2kafka -brokers=kafka-broker:9092

# With SASL authentication (SHA-256)
docker run -d -p 8080:8080 rest2kafka \
  -brokers=kafka-broker:9092 \
  -username=your_username \
  -passwd=your_password \
  -encription=256

# With SASL authentication (SHA-512)
docker run -d -p 8080:8080 rest2kafka \
  -brokers=kafka-broker:9092 \
  -username=your_username \
  -passwd=your_password \
  -encription=512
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

For SASL authentication with Docker Compose, modify the `rest2kafka` service command:

```yaml
services:
  rest2kafka:
    build: .
    ports:
      - "8080:8080"
    command: 
      - "-brokers=kafka:9092"
      - "-username=your_username"
      - "-passwd=your_password"
      - "-encription=256"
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
- `-username`: SASL username (optional, required for SASL authentication)
- `-passwd`: SASL password (optional, required for SASL authentication)

  Both `-username` and `-passwd` must be supplied together: exactly one of them makes the service refuse to start (`SASL credentials incomplete`) instead of silently connecting without authentication.
- `-encription`: Encryption mode for SASL - either `256` (SHA-256) or `512` (SHA-512) (default: `256`)
- `-bodylimit`: Maximum request body size in bytes (default: 4 MiB)
- `-version`: Print the version and exit

## Usage

Send messages to Kafka through the REST API:

```bash
# Send a single message
curl -X POST http://localhost:8080/send \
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

## Publish a batch

```sh
curl http://localhost:8080/send \
  -H 'Content-Type: application/json' \
  -d '{"topic":"orders","messages":[{"key":"order-42","message":{"status":"paid"}}]}'
```

Responses are JSON: `{"sent": N, "failed": M, "errors": [...], "success": bool}`.

- `200` — the batch was processed; check `success`/`sent`/`failed` in the body for partial failures.
- `400` — malformed JSON or an invalid topic.
- `413` — request body larger than `-bodylimit`.
- `404` — any other path.
