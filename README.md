# rest2kafka

`rest2kafka` is a Go service for applications that need to publish JSON to Apache Kafka without a Kafka client. Send a batch to `/send`, specifying one topic for the whole request. Each item becomes a separate Kafka record: `key` is the record key and `message` is its raw JSON value. The optional `header` field is ignored.

## Run locally

With Go 1.22.5 or newer and a reachable Kafka broker, run:

```sh
go run . -brokers localhost:9092
```

The HTTP server listens on port 8080. `-brokers` accepts a comma-separated list and defaults to `localhost:9092`. For Kafka SASL/SCRAM authentication, supply both `-username` and `-passwd`. The flag `-encription` (spelled this way in the CLI) selects the SCRAM hash: `256` (default) or `512`. `-bodylimit` sets the maximum request body size in bytes (default 4 MiB).

The Kafka producer is created once at startup and reused for every request. The server shuts down gracefully on SIGINT/SIGTERM.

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
