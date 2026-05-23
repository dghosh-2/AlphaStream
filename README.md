# AlphaStream

AlphaStream is a production-oriented financial market data platform: **Python** workers ingest public market data, **RabbitMQ** streams raw and normalized events, **PostgreSQL** stores normalized relational data, **Redis** caches hot reads and supports deduplication, **S3 (LocalStack locally)** stores raw/normalized artifacts, a **FastAPI** service exposes a REST API, and a **Go** gateway adds edge rate limiting, structured logging, and response caching. A small **nginx**-hosted dashboard visualizes prices and macro series.

## Architecture (ASCII)

```
                 +-----------+        +------------+
  yfinance/----+ | ingestion |--raw->| RabbitMQ   |
  EDGAR/------+  | workers    |       | raw_data   |
  FRED/-------+  +-----------+        +-----+------+
  AlphaVantage|                             |
              v                             v
       +--------------+              +-----+------+
       | pandas        |--normalized>| RabbitMQ    |
       | normalization |             | normalized |
       +--------------+             +-----+------+
                                           |
                         +-----------------+------------------+
                         v                 v                  v
                   +-----------+    +-----------+      +-----------+
                   | Postgres  |    | Redis     |      | S3        |
                   +-----------+    +-----------+      +-----------+
                         ^
                         |
                   +-----------+      +-----------+
                   | FastAPI   |<-----| Go gateway|
                   | :8000     |      | :8080     |
                   +-----------+      +-----------+
                         ^
                         |
                   +-----------+
                   | Dashboard |
                   | nginx:3000|
                   +-----------+
```

## Key design decisions

- **Fanout raw exchange** keeps ingestion publishers simple; **direct normalized exchange** routes record types (`price`, `macro`, `filing`, `security`) to a single durable storage queue with multiple bindings.
- **Idempotency** is enforced twice: Redis hashes in normalization (avoid re-transform storms) and Redis keys in storage (avoid double-writes if messages are redelivered).
- **Upserts** in Postgres use PostgreSQL `ON CONFLICT` constraints for safe replays.
- **Go gateway** uses `net/http` + `httputil.ReverseProxy` with a fixed-window per-IP limiter (100 requests/minute) and a small in-memory GET cache (30s) to reduce load on Python.
- **LocalStack** provides S3 compatibility without AWS credentials for local `docker compose` workflows.

## Quickstart (Docker Compose)

1. Copy environment template:

```bash
cp .env.example .env
# add FRED_API_KEY and ALPHAVANTAGE_API_KEY for those sources
```

2. Start the stack:

```bash
docker compose up --build
```

Services:

- Postgres: `localhost:5432`
- Redis: `localhost:6379`
- RabbitMQ AMQP: `localhost:5672`, management UI: `http://localhost:15672` (guest/guest)
- LocalStack S3: `http://localhost:4566`
- FastAPI docs: `http://localhost:8000/docs`
- Go gateway: `http://localhost:8080`
- Dashboard: `http://localhost:3000`

> Note: `alphastream/storage/schema.sql` is a **reference DDL** mirror; the dockerized Postgres schema is applied via **Alembic** on API startup.

## Running components individually

Inside the repo (with dependencies installed):

```bash
export PYTHONPATH=.
python -m alembic upgrade head
uvicorn alphastream.api.main:app --reload --port 8000
```

Ingestion workers:

```bash
export PYTHONPATH=.
python -m alphastream.ingestion.yfinance_worker --tickers AAPL,MSFT
python -m alphastream.ingestion.fred_worker --series FEDFUNDS,CPIAUCSL,UNRATE
python -m alphastream.ingestion.edgar_worker --ciks 320193
python -m alphastream.ingestion.alphavantage_worker --tickers IBM
```

Normalization + storage consumers:

```bash
export PYTHONPATH=.
python -m alphastream.normalization.consumer
python -m alphastream.storage.consumer
```

Pipeline orchestrator:

```bash
export PYTHONPATH=.
python -m alphastream.pipeline.run --tickers AAPL --sources yfinance,fred
```

Go gateway:

```bash
cd gateway
go run .
```

## Example API calls (through the gateway)

```bash
curl -s http://localhost:8080/api/v1/health
curl -s http://localhost:8080/api/v1/securities | head
curl -s "http://localhost:8080/api/v1/prices/AAPL?start=2023-01-01" | head
curl -s http://localhost:8080/api/v1/prices/AAPL/latest
curl -s http://localhost:8080/api/v1/macro/FEDFUNDS | head
curl -s http://localhost:8080/api/v1/filings/320193 | head
curl -s http://localhost:8080/api/v1/pipeline/status
curl -s -X POST http://localhost:8080/api/v1/pipeline/run \
  -H 'content-type: application/json' \
  -d '{"tickers":["AAPL"],"sources":["yfinance","fred"]}'
```

## Scheduling example (cron)

Run nightly ingestion via the scheduler entrypoint:

```cron
0 6 * * * cd /opt/alphastream && PIPELINE_TICKERS=AAPL,MSFT PIPELINE_SOURCES=yfinance,fred /usr/bin/python -m alphastream.pipeline.scheduler >> /var/log/alphastream.log 2>&1
```

## CI

GitHub Actions workflow: `.github/workflows/ci.yml` runs **ruff**, **pytest + coverage**, **go test**, and **docker builds** for the API and gateway images.

## Repository layout

- `alphastream/ingestion/` — source-specific ingestion workers
- `alphastream/normalization/` — pandas transforms + RabbitMQ consumer
- `alphastream/broker/` — RabbitMQ topology + publishers/consumers
- `alphastream/storage/` — ORM models, writers, SQL reference, consumers
- `alphastream/api/` — FastAPI routers/schemas
- `alphastream/pipeline/` — orchestration CLI + cron helper
- `gateway/` — Go reverse proxy + rate limit + cache + metrics
- `dashboard/` — static terminal-style UI
- `docker/` — Dockerfiles + API entrypoint + nginx config for dashboard
- `tests/` — pytest suite
