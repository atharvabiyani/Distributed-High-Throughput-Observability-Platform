# Distributed High-Throughput Observability Platform

End-to-end **telemetry pipeline** that streams JVM flight-recorder metrics through **Kafka-compatible messaging** into **ClickHouse**—built to demonstrate how production-style observability stacks handle **durability, batching, and backpressure**.

[![Go](https://img.shields.io/badge/Go-1.24+-00ADD8?style=flat&logo=go)](https://go.dev/)
[![Java](https://img.shields.io/badge/Java-21-ED8B00?style=flat&logo=openjdk&logoColor=white)](https://openjdk.org/)
[![Docker](https://img.shields.io/badge/Docker-Compose-2496ED?style=flat&logo=docker&logoColor=white)](https://docs.docker.com/compose/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

---

## Why this project

Modern observability rarely pushes straight from an app into a database. You usually insert a **message bus** so spikes don’t crush the warehouse, use **schemas** so services agree on payloads, and **batch** writes for efficiency. This repo is a **small but faithful slice** of that pattern: multi-broker Redpanda, a Go consumer with commit-after-write semantics, Schema Registry + Avro from Java, and a columnar store for analytics-shaped queries.

**Good fit for a resume** if you want to talk about: event-driven architecture, stream processing tradeoffs, JVM observability (JFR), polyglot services, Dockerized local clusters, and operational hooks (health checks).

---

## Architecture

```mermaid
flowchart LR
  subgraph producers
    A[Telemetry Agent\nJava + JFR]
  end
  subgraph messaging
    R[Redpanda cluster\n3 brokers]
    SR[Schema Registry]
  end
  subgraph storage
    I[Go Ingestor\nbatch + /health]
    CH[(ClickHouse\nMergeTree)]
  end
  A -->|Avro + Confluent wire| R
  A -.->|register schema| SR
  R -->|telemetry_stream| I
  I -->|INSERT batches| CH
```

| Stage | Responsibility |
|--------|----------------|
| **Telemetry Agent** | `RecordingStream` for `jdk.CPULoad` (periodic) and `jdk.GCHeapSummary`; pooled event slots; Kafka producer with client-side batching (`linger.ms`, `batch.size`). |
| **Redpanda** | Kafka-compatible log; three brokers for a realistic local topology; Schema Registry on broker 0. |
| **Ingestor** | Consumer group reads `telemetry_stream`; **batch insert** every **500 ms** or **1000** rows; **commits offsets only after** successful ClickHouse write; **`GET /health`** for liveness. |
| **ClickHouse** | `observability.telemetry_stream` — time-ordered analytics table (`MergeTree`, `ORDER BY (service, ts)`). |

---

## Features

- **3-node Redpanda** cluster via Docker Compose (seeded broker topology).
- **ClickHouse** with init SQL for the `observability` database and `telemetry_stream` table.
- **Go ingestor**: dual decode path — **Confluent-encoded Avro** (JFR agent) and **JSON** (manual testing).
- **Java telemetry agent**: JFR Event Streaming API, **Avro** payloads, Schema Registry integration, bounded queue + object pooling to keep the hot path light.
- **Operational surface**: ingestor HTTP **liveness** on host port **8088** → container **8080**.
- **Demo script**: `./run-demo.sh` builds the stack, ensures the topic, probes health, and samples ClickHouse.

---

## Quick start

**Prerequisites:** [Docker](https://docs.docker.com/get-docker/) with Compose v2, ~4 GB free RAM for the full stack.

```bash
git clone https://github.com/atharvabiyani/distributed-observability.git
cd distributed-observability

chmod +x run-demo.sh
./run-demo.sh
```

*(If your GitHub username or repo name differs, adjust the clone URL. `ingestor/go.sum` is committed; run `cd ingestor && go mod tidy` only after changing dependencies.)*

**Manual equivalent:**

```bash
docker compose up -d --build
# wait ~30s for brokers + registry
docker compose exec redpanda-0 rpk topic create telemetry_stream -p 3 -r 3 2>/dev/null || true
curl -s http://localhost:8088/health
docker exec clickhouse clickhouse-client -q \
  "SELECT ts, service, trace_id, left(payload, 80) FROM observability.telemetry_stream ORDER BY ts DESC LIMIT 5 FORMAT Pretty"
```

**Useful debugging:**

```bash
docker compose logs -f telemetry-agent ingestor
docker compose exec redpanda-0 rpk topic consume telemetry_stream -n 5
```

---

## Configuration (high level)

| Component | Environment variables |
|-----------|------------------------|
| **Ingestor** | `KAFKA_BROKERS`, `KAFKA_TOPIC`, `KAFKA_GROUP`, `CLICKHOUSE_ADDR`, `BATCH_MAX_RECORDS`, `BATCH_INTERVAL_MS`, `HTTP_ADDR` |
| **Telemetry Agent** | `KAFKA_BOOTSTRAP_SERVERS`, `SCHEMA_REGISTRY_URL`, `KAFKA_TOPIC`, `CPU_PERIOD_MS`, `QUEUE_CAPACITY`, `POOL_PREALLOC` |

Ports exposed on **localhost** (see `docker-compose.yaml`): ClickHouse **8123** / **9000**, Redpanda Kafka **19092** / **29092** / **39092**, ingestor health **8088**.

---

## Repository layout

```text
.
├── README.md
├── LICENSE
├── docker-compose.yaml      # Redpanda x3, ClickHouse, ingestor, telemetry-agent
├── run-demo.sh              # One-shot demo
├── clickhouse/init/         # DDL on first ClickHouse start
├── ingestor/                # Go service (Kafka → ClickHouse)
│   ├── Dockerfile
│   ├── go.mod
│   ├── main.go
│   └── jfr_avro.go          # Avro decode (hamba/avro)
└── telemetry-agent/         # Java JFR → Kafka (Avro)
    ├── Dockerfile
    ├── pom.xml
    └── src/main/
        ├── java/com/observability/agent/   # RecordingStream, encoder, pools
        └── resources/avro/JfrTelemetry.avsc
```

---

## Design notes (interview-friendly)

1. **Backpressure:** Offsets are committed **after** ClickHouse accepts a batch. If the database stalls, the consumer does not advance commits, so messages remain available in the log (within retention).
2. **Agent overhead:** JFR callbacks only copy into **pre-allocated** slots; Avro encoding and `KafkaProducer.send` run on a **dedicated thread**; **CPU load** sampling defaults to **1 Hz**; producer **compression is off** to favor CPU on small dev hardware.
3. **Bounded memory:** If the agent’s queue fills, events are **dropped** (counted) rather than unbounded buffering—explicit tradeoff for stability under overload.

---

## Publishing to GitHub

1. Create a new repository on GitHub (empty repo, no auto-generated README if you want a clean first push).
2. If your username or repo slug is **not** `atharvabiyani/distributed-observability`, update:
   - `ingestor/go.mod` — the `module` line
   - clone / remote URLs in this README
   - `LICENSE` — copyright name if you want it to match your legal name
3. From this project directory:

   ```bash
   git init
   git add .
   git status   # confirm only this project’s files are listed
   git commit -m "Initial commit: distributed observability pipeline"
   git branch -M main
   git remote add origin https://github.com/atharvabiyani/distributed-observability.git
   git push -u origin main
   ```

4. **`ingestor/go.sum`** is included for reproducible builds—keep it in version control.

---

## Resume bullets (copy & adapt)

- Designed a **multi-broker Kafka-compatible** messaging layer (Redpanda) with **Schema Registry** and **Avro** for versioned telemetry payloads.
- Implemented a **Go streaming consumer** with **time- and size-based batching**, **at-least-once** semantics via post-write offset commits, and a **Kubernetes-style liveness** endpoint.
- Built a **Java 21** service using the **JFR Event Streaming API** (`jdk.CPULoad`, `jdk.GCHeapSummary`) with **pooled buffers** and producer tuning aimed at **low overhead**.
- Containerized the full path with **Docker Compose** and documented **end-to-end** local operation for demos and interviews.

---

## Limitations & honest next steps

- The telemetry agent observes **the JVM it runs in**; embedding or attaching to **other** JVMs would be a natural extension.
- No TLS/auth on brokers or ClickHouse in this demo—appropriate for **local** use only.
- Optional extensions: Grafana + ClickHouse datasource, Prometheus metrics from the ingestor, CI workflow (`go test`, `mvn verify`, Compose smoke test).

---

## License

This project is released under the [MIT License](LICENSE).

---

<p align="center">
  <sub>Built as a portfolio / learning project for distributed observability patterns.</sub>
</p>
