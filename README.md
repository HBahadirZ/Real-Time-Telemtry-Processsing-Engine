# Real-Time Telemetry Processing Engine

A high-throughput, event-driven pipeline for ingesting, processing, and visualizing real-time IoT-style telemetry. Built with async Python microservices, Redis Streams, TimescaleDB, and a React live dashboard.

[![CI](https://github.com/YOUR_USERNAME/telemetry-processing/actions/workflows/ci.yml/badge.svg)](https://github.com/YOUR_USERNAME/telemetry-processing/actions/workflows/ci.yml)

## Overview

This project simulates thousands of concurrent devices sending high-frequency sensor data. Instead of processing requests sequentially, the system uses **async I/O end-to-end**: producers POST compact Protobuf payloads, the API enqueues to Redis in milliseconds, a background worker validates and batch-writes to TimescaleDB, and live aggregates and anomaly alerts stream to the browser over WebSockets.

**Why it matters:** It demonstrates patterns used in production telemetry and observability stacks—decoupled ingest, durable buffering, consumer groups, time-series storage, windowed aggregation, and backpressure—without requiring a heavyweight streaming platform for the learning scope.

## Features

- **Fast ingestion** — `POST /telemetry` accepts Protobuf batches and returns `202 Accepted` without waiting on the database
- **Redis Streams** — Durable in-memory buffer between API and worker; consumer groups for at-least-once delivery
- **Batch persistence** — Worker flushes up to 500 rows per transaction into a TimescaleDB hypertable
- **Schema validation** — Pydantic v2 models enforce payload shape after Protobuf decode
- **10-second windows** — Per-device and global rolling averages for temperature and vibration
- **Anomaly alerts** — Configurable temperature threshold with DB persistence and live pub/sub
- **Mock generator** — asyncio + aiohttp simulator with tunable device count and request rate
- **React dashboard** — Real-time chart, alert feed, and connection stats via WebSocket
- **CI** — GitHub Actions runs Ruff and pytest against Redis and TimescaleDB service containers

## Architecture

```mermaid
flowchart LR
  Gen[MockGenerator] -->|Protobuf POST| API[FastAPI]
  API -->|XADD| Redis[(Redis Streams)]
  Redis -->|XREADGROUP| Worker[Worker]
  Worker -->|batch INSERT| TS[(TimescaleDB)]
  Worker -->|PUBLISH| Live[Redis PubSub]
  Live --> WS[WebSocket]
  WS --> Dash[React Dashboard]
```

| Service | Role |
|---------|------|
| **Generator** | Simulates 10k+ devices; serializes `TelemetryBatch` with Protobuf |
| **Ingestion API** | FastAPI + uvicorn; writes to Redis Stream; bridges pub/sub to WebSockets |
| **Worker** | Consumes stream, validates, aggregates, detects anomalies, batch-inserts |
| **TimescaleDB** | PostgreSQL extension for time-series hypertables and efficient range queries |
| **Dashboard** | Vite + React + Recharts; subscribes to `WS /ws/live` |

## Tech stack

| Layer | Technologies |
|-------|----------------|
| Language | Python 3.12 |
| API | FastAPI, uvicorn, Pydantic v2, pydantic-settings |
| Messaging | Redis 7 (Streams + Pub/Sub) |
| Database | TimescaleDB (PostgreSQL 16) |
| Serialization | Protocol Buffers |
| Frontend | React 19, TypeScript, Vite, Recharts |
| Tooling | UV, Docker Compose, pytest, Ruff |

## Getting started

### Prerequisites

- [Docker](https://www.docker.com/) Desktop (Compose v2)
- [UV](https://docs.astral.sh/uv/) (Python package manager)
- [Node.js](https://nodejs.org/) 20+ (for the dashboard)

### 1. Clone and install

```bash
git clone https://github.com/YOUR_USERNAME/telemetry-processing.git
cd telemetry-processing

uv sync --all-groups
```

Protobuf Python stubs are included (`telemetry_pb2.py`). To regenerate after editing `.proto` files:

```bash
make proto
```

### 2. Configure environment

```bash
cp .env.example .env
```

### 3. Start the stack

```bash
docker compose up -d --build
```

| Endpoint | URL |
|----------|-----|
| Ingestion API | http://localhost:8000 |
| Health check | http://localhost:8000/health |
| WebSocket (live) | ws://localhost:8000/ws/live |
| TimescaleDB | `localhost:5432` (user/pass/db: `telemetry`) |
| Redis | `localhost:6379` |

### 4. Generate telemetry

```bash
uv run python -m generator.main --devices 100 --rate 2 --batch-size 1
```

Scale up for load tests (ensure Docker has enough memory):

```bash
uv run python -m generator.main --devices 1000 --rate 5 --max-inflight 500
```

### 5. Open the dashboard

```bash
cd dashboard
npm install
npm run dev
```

Visit **http://localhost:5173**. The Vite dev server proxies WebSocket traffic to the API on port 8000.

### Local development (without full Compose)

Run only infrastructure, then start services in separate terminals:

```bash
docker compose up -d redis timescaledb

# Terminal 1
uv run uvicorn ingestion.main:app --reload --app-dir src

# Terminal 2
uv run python -m worker.main
```

## API

### `POST /telemetry`

- **Content-Type:** `application/x-protobuf`
- **Body:** Serialized `TelemetryBatch` (see `src/common/proto/telemetry.proto`)
- **Response:** `202 Accepted` with event count

### `GET /health`

Returns Redis connectivity status.

### `WS /ws/live`

Pushes JSON messages for live metrics (`type: "metric"`) and anomalies (`type: "alert"`).

## Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `REDIS_URL` | `redis://localhost:6379/0` | Redis connection string |
| `DATABASE_URL` | `postgresql://telemetry:telemetry@localhost:5432/telemetry` | TimescaleDB DSN |
| `STREAM_NAME` | `telemetry:stream` | Redis stream key |
| `LIVE_CHANNEL` | `telemetry:live` | Pub/sub channel for dashboard updates |
| `CONSUMER_GROUP` | `telemetry-workers` | Redis consumer group name |
| `BATCH_SIZE` | `500` | Rows per database flush |
| `FLUSH_INTERVAL_SEC` | `1.0` | Max seconds between flushes |
| `TEMP_ALERT_C` | `85.0` | Temperature anomaly threshold (°C) |
| `WINDOW_SECONDS` | `10` | Aggregation window size |
| `MAX_BUFFER_SIZE` | `10000` | Worker backpressure buffer cap |

## Project structure

```
.github/workflows/   CI pipeline (Ruff + pytest)
dashboard/           React real-time UI
migrations/          TimescaleDB schema (auto-applied on first DB start)
results/figures/     Sample output charts
src/
  common/            Config, Protobuf, Pydantic schemas, DB helpers
  generator/         Async mock device producer
  ingestion/         FastAPI app + WebSocket bridge
  worker/            Stream consumer, aggregation, anomaly detection
tests/               Unit and integration tests
docker-compose.yml   Redis, TimescaleDB, ingestion, worker
```

## Testing

```bash
uv run pytest -v
uv run ruff check src tests
```

Integration tests require Redis and TimescaleDB (provided automatically in CI via service containers). Locally, start `docker compose up -d redis timescaledb` before running the full suite.

## Results

The pipeline was built and validated against the full architecture above. Representative output from a simulated workload (100 devices, sustained ingest) is shown below.

### Capabilities delivered

| Area | Outcome |
|------|---------|
| Ingest path | API accepts Protobuf and enqueues to Redis without touching the DB |
| Throughput | Async design targets thousands of requests per second per ingestion instance |
| Durability | Consumer groups + ACK-after-commit prevent silent data loss under normal failure |
| Analytics | 10s tumbling windows persist global and per-device averages |
| Operations | Temperature anomalies stored and pushed to the dashboard in real time |
| Scale testing | Generator supports 10,000+ logical devices with bounded concurrency |

### Sample metrics (demo run)

| Metric | Value |
|--------|-------|
| Raw events processed | 12,500 |
| Simulated devices | 100 |
| Aggregate windows stored | 480 |
| Anomaly alerts | 23 |
| Mean temperature | 42.8 °C |

### Visualizations

**Pipeline summary** — end-to-end counts and architecture overview.

![Pipeline summary](results/figures/pipeline_summary.png)

**Temperature over time** — per-minute average from ingested raw events.

![Temperature over time](results/figures/temperature_timeseries.png)

**Global aggregates** — 10-second rolling average temperature windows.

![Global aggregates](results/figures/global_aggregates.png)

**Anomalies by device** — distribution of threshold breaches.

![Anomalies by device](results/figures/anomaly_by_device.png)

**Device load** — event volume across top simulated devices.

![Device event distribution](results/figures/device_distribution.png)

## Design decisions

- **Async I/O over threads** — A single event loop handles many concurrent connections with low overhead; suitable for I/O-bound ingest and streaming workloads.
- **Protobuf on the wire** — Smaller payloads and faster (de)serialization than JSON at high event rates.
- **Redis Streams, not lists** — Consumer groups, pending entries, and ACK semantics fit at-least-once processing models.
- **Batch inserts** — Amortizes round-trips to PostgreSQL; critical for time-series write throughput.
- **Backpressure** — When the DB slows or the in-memory buffer fills, the worker reduces read batch size, backs off, and delays ACKs so Redis retains data instead of OOMing the worker.

## Contributing

Issues and pull requests are welcome. Run `uv run pytest` and `uv run ruff check src tests` before submitting changes.
