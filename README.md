# Match event pipeline

A minimal, production-ready prototype service that collects real-time game events, orders them per match, transforms them into a compact binary (Protobuf) format, and streams them to internal clients over gRPC.

## Architecture Overview

```
 HTTP clients                          gRPC clients
     |                                      ^
     v                                      |
 /ingest (POST)                     EventStream.Subscribe
     |                                      ^
     v                                      |
 IngestHandler -> IngestService        gRPC Server
                    |                       ^
                    v                       |
              Processor (goroutine)    PubSub (fan-out)
              - per-match ReorderBuffer     ^
              - periodic flush              |
              - lateness detection     Publish()
                    |                       |
                    +--------> Save --------+
                               |
                          ObjectStore (mock)
```

**Pipeline flow:**

1. **Ingest** — HTTP handler accepts GZIP-compressed or plain JSON batches (up to 1 MB), stamps server arrival time, and sends events to the processor via a buffered channel.
2. **Process** — A single goroutine reads from the channel, fans out events into per-match `ReorderBuffer`s (generic min-heap), and periodically flushes events ordered by timestamp.
3. **Persist** — Flushed events are serialized to Protobuf and saved to a mock `ObjectStore`.
4. **Deliver** — After persistence, events are published via an in-process pub/sub to all subscribed gRPC stream clients.
5. **Shutdown** — On SIGINT/SIGTERM, the processor drains in-flight events and performs a final flush before exiting.

## API Semantics

### HTTP Ingest (`POST /ingest`)

- **Accepted (202):** The batch was accepted into the processing pipeline. Events are processed asynchronously; persistence and gRPC delivery happen after ordering and transformation.
- **Payload:** GZIP-compressed or plain JSON array of events. Max 1 MB.
- **Event shape:** `{"match_id": "...", "timestamp": <unix_ns>, "payload": <arbitrary JSON>}`

### gRPC EventStream (`Subscribe`)

- **Empty `match_ids`:** An empty list means no subscriptions; the client receives nothing.
- **Slow clients:** The pub/sub layer drops events for slow subscribers to avoid blocking the pipeline. Drops are reported by the `eventstream_events_dropped_total{reason="slow_consumer"}` metric.

## Observability

- **Prometheus metrics** at `GET /metrics` (`:8080`):
  - `eventstream_events_ingested_total` — events accepted at ingest
  - `eventstream_events_dropped_total{reason}` — dropped events (`channel_full`, `late`, `slow_consumer`)
  - `eventstream_events_persisted_total` — events saved to object storage
  - `eventstream_events_delivered_grpc_total` — events sent to gRPC subscribers
  - `eventstream_processor_buffer_depth` — current events buffered across all matches
  - `eventstream_ingest_batch_size` — histogram of batch sizes
- **OpenTelemetry traces** emitted to stderr. Spans cover: `ingest.batch`, `processor.flush_and_deliver`, `grpc.Subscribe`.

## Build & Run

### Locally

```bash
go build -o eventstream ./cmd/server
go build -o subscriber ./cmd/subscriber
./eventstream
```

- HTTP: `http://localhost:8080` (`/ingest`, `/metrics`)
- gRPC: `localhost:9090`

### gRPC Subscriber Client

A CLI tool to subscribe to live events over gRPC:

```bash
# Terminal 1: start the server
./eventstream

# Terminal 2: subscribe to matches
./subscriber --matches match-1,match-2,match-3

# Terminal 3: send events
./scripts/loadtest.sh
```

Events will appear in terminal 2 in real time. Use `--addr` to change the gRPC address (default `localhost:9090`).

### Docker Compose

```bash
# Terminal 1: start the service and Prometheus
docker compose up --build

# Terminal 2 (optional): subscribe to live events
go run ./cmd/subscriber --matches match-1,match-2,match-3

# Terminal 3 (optional): run the load test
./scripts/loadtest.sh
```

- HTTP API: `http://localhost:8080` (`/ingest`, `/metrics`)
- Prometheus UI: `http://localhost:9091`
- gRPC: `localhost:9090`

## Tests

```bash
go test ./...
```

**Test coverage includes:**

| Test | Requirement |
|------|-------------|
| `TestReorderBuffer_TableDriven` | Correct ordering logic |
| `TestProcessor_GracefulShutdown_FlushesInFlightEvents` | Graceful shutdown with in-flight events flushed |
| `TestPublish_SlowSubscriberDropsEvents` | Concurrency edge-case (slow subscriber) |
| `TestMetrics_Dropped*`, `TestMetrics_Persisted*` | Observability metrics correctness |
| `TestInitTracerProvider` | Tracing initialization |
| `TestSubscribe_TableDriven` | gRPC subscribe/delivery |
| `TestHandler_ServeHTTP_TableDriven` | HTTP ingest (GZIP, size limit, errors) |

## Load Test

```bash
# Start the server first, then:
./scripts/loadtest.sh http://localhost:8080 1000 10
```

Parameters: `[HOST] [TOTAL_REQUESTS] [CONCURRENCY]`. Each request sends a batch of 5 events.

**Sample results (local, Apple M-series):**

| Requests | Concurrency | Duration | Req/s | Events/s |
|----------|-------------|----------|-------|----------|
| 1000     | 10          | 1.68s    | 595   | 2976     |

*Results will vary by hardware. Run the script to get your own numbers.*
