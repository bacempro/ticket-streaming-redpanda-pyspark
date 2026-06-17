# Real-time ticket streaming — Redpanda + PySpark Structured Streaming

An end-to-end **real-time data pipeline** for client support tickets: a Python producer streams events into a **Redpanda** (Kafka-compatible) broker, a **PySpark Structured Streaming** job consumes them, enriches each ticket and computes live aggregates, and writes the results to **Parquet** — all orchestrated with **Docker Compose** and runnable with a single command.

This project has two parts:

1. **Architecture & design** — a hybrid cloud data platform (AWS) where a Kafka/Redpanda layer is the streaming backbone. See [`docs/architecture/design.md`](docs/architecture/design.md) and the [hybrid architecture diagram](docs/architecture/hybrid-architecture.png).
2. **Streaming POC (this repo's runnable code)** — a working prototype of that streaming layer, documented below.

> Data is fully **synthetic** (randomly generated tickets) — no PII, no licensing concern.

---

## Pipeline diagram

```mermaid
flowchart TD
    subgraph Docker Compose
        RP[Redpanda broker]
        INIT[redpanda-init\ncreate topic client_tickets]
        PROD[Producer container\nPython + kafka-python]
        SPARK[PySpark streaming job\napache/spark:4.0.2-python3]
        CHK[Docker volume\nSpark checkpoints]
    end

    INIT --> RP
    PROD -->|publish JSON tickets| RP
    RP -->|consume topic client_tickets| SPARK

    SPARK -->|enrichment:\nsupport_team| ENRICHED[enriched_tickets\nParquet]
    SPARK -->|aggregation:\ncount by type/priority/team| SNAPSHOT[ticket_counts_snapshot\nParquet]
    SPARK -->|micro-batch history| HISTORY[ticket_counts_history\nParquet]
    SPARK --> CHK

    subgraph Host machine
        EXPORTS[./exports]
    end

    ENRICHED --> EXPORTS
    SNAPSHOT --> EXPORTS
    HISTORY --> EXPORTS
```

A higher-resolution diagram is in [`docs/streaming-diagram.png`](docs/streaming-diagram.png).

---

## How it works

1. **Producer** — a Python script generates random support tickets and publishes them as JSON to the `client_tickets` topic.
2. **Redpanda** — Kafka-compatible streaming broker; easy to connect from Python and Spark.
3. **PySpark streaming job** — reads the topic in streaming mode, parses JSON with an **explicit schema**, enriches each ticket with a `support_team`, computes aggregate counts by request type / priority / team, and writes Parquet.
4. **Export layer** — three Parquet outputs: enriched tickets (incremental), a current aggregate snapshot, and an append-only history of snapshots.

Production-minded details: a **healthcheck** on the broker, a dedicated **`redpanda-init`** service that creates the topic before dependents start (ordered `depends_on`), **checkpointed** streaming for restart-safety, and a `foreachBatch` sink for the aggregate writes.

---

## Repository structure

```text
ticket-streaming-redpanda-pyspark/
├── docker-compose.yml          # redpanda + redpanda-init + producer + spark-job
├── producer/                   # Dockerfile, requirements.txt, producer_tickets.py
├── spark/                      # Dockerfile, requirements.txt, streaming job + Parquet check
└── docs/
    ├── architecture/           # Exercise 1: hybrid AWS design (design.md + diagram)
    ├── streaming-diagram.png   # pipeline diagram
    └── streaming-diagram.txt
```

`exports/` and `checkpoints/` are created at runtime and are gitignored.

---

## Data model

Example generated ticket:

```json
{
  "ticket_id": "9d0a3f7c-3f95-4f69-a83f-3f35f4f0e2a1",
  "client_id": 4821,
  "created_at": "2026-04-09T20:15:44.127Z",
  "request": "Impossible de se connecter à la plateforme",
  "request_type": "technical",
  "priority": "high"
}
```

- **Request types:** `technical`, `billing`, `account`, `delivery`
- **Priority levels:** `low`, `medium`, `high`, `urgent`
- **Support-team enrichment:** `technical → Equipe Technique`, `billing → Equipe Facturation`, `account → Equipe Comptes`, `delivery → Equipe Logistique`

---

## How to run

Prerequisites: Docker + Docker Compose.

```bash
# Build and start all services
docker compose up --build

# Follow logs
docker compose logs -f producer
docker compose logs -f spark-job

# Verify exported Parquet files
docker compose exec spark-job python /app/check_parquet_exports.py

# Stop (and optionally remove volumes)
docker compose down
docker compose down -v
```

The Parquet outputs land in `exports/` on the host: `enriched_tickets`, `ticket_counts_snapshot`, `ticket_counts_history`. The `check_parquet_exports.py` script validates schema, row counts, sample data, and aggregate consistency.

---

## Key technical choices

- **Redpanda** — Kafka-compatible and lightweight, ideal for a streaming POC.
- **Explicit Spark schema** — control over types, avoids schema-inference surprises.
- **Parquet** — analytical columnar storage, better than JSON for reuse.
- **Separate detail vs aggregate exports** — enriched tickets for analysis; snapshot/history for monitoring and reporting.
- **Docker Compose** — one-command reproducibility.

### Notable issues solved
- **Startup ordering** — added `redpanda-init` to create the topic before producer/Spark start.
- **Restart-safety** — checkpointing; clearing stale checkpoints/exports recovers from a hard stop.
- **Spark Ivy cache in Docker** — set an absolute `IVY_HOME`/`HOME` and aligned the `spark-sql-kafka` connector with Spark 4.0.2.

> The pipeline was first prototyped locally on Windows (which needed Hadoop `winutils` setup); the Dockerized version is the recommended, reproducible setup and is what this repo ships.
