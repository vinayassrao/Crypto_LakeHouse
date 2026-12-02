# Crypto Market Data Lakehouse

A hybrid streaming + batch data engineering pipeline built on free, local tooling with **PostgreSQL** and **Django**.

> **Data Engineering Portfolio Project:** This project ingests public cryptocurrency market data purely to practice data engineering (streaming ingestion, batch orchestration, ELT modelling, data quality gates, and serving). It produces no buy/sell signals, executes no trades, and gives no financial advice.

## Architecture

```text
STREAMING PATH
Coinbase WebSocket ──trades──▶ ingestion/producer.py ──▶ Kafka (trades.raw)
                                                               │
                                                     ingestion/consumer.py
                                                               ▼
BATCH PATH                                       PostgreSQL (warehouse db: public.raw_*)
Coinbase REST candles ◀─daily─ Airflow DAG ────────────────────┘
                                                               │
                                                   dbt (analytics schema)
                                                   staging (views) ─▶ marts (tables)
                                                               │
                                                        dbt tests (gates)
                                                               │
                                               Django + PostgreSQL (dashboard/)
                                               Web UI + JSON API + Read-Only Admin
```

## Tech Stack

| Layer | Technology | Why |
|-------|-----------|-----|
| Language | Python | Ingestion, DAGs, Django web/API serving |
| Streaming | Apache Kafka (KRaft) | Industry-standard event log between producer & consumer |
| Orchestration | Apache Airflow 2.9 | Batch scheduler for daily Coinbase REST candles |
| Transformation | dbt (`dbt-postgres`) | Modular SQL ELT (`staging` views → `marts` tables) |
| Warehouse | PostgreSQL 16 | Concurrent client-server warehouse + Django backend |
| Data Quality | dbt tests | Automated assertions that fail on bad rows |
| Serving / UI | Django 6 + Chart.js | Web dashboard, JSON API endpoints, and read-only Admin |
| Containers | Docker + Compose | Reproducible local infrastructure |

## Repository Structure

```text
.
├── docker-compose.yml              # Kafka, warehouse Postgres, Airflow Postgres, Airflow
├── requirements.txt                # Pinned Python dependencies
├── .env.example                    # Environment variable template
├── ingestion/
│   ├── db.py                       # Shared psycopg2 warehouse helper
│   ├── producer.py                 # Coinbase WebSocket -> Kafka (with sequence-gap logging)
│   └── consumer.py                 # Kafka -> Postgres public.raw_trades
├── airflow/dags/
│   ├── daily_candles_dag.py        # Daily Coinbase REST candles -> public.raw_candles
│   └── dbt_run_dag.py              # Documented production dbt orchestration note
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml                # Targets warehouse.analytics
│   └── models/
│       ├── schema.yml              # dbt data quality tests
│       ├── staging/                # stg_trades, stg_candles (views)
│       └── marts/                  # dim_pair, fact_trades, agg_hourly_ohlc,
│                                   # agg_daily_volume, reconciliation (tables)
└── dashboard/
    ├── manage.py
    ├── config/                     # Django settings & URL routing (PostgreSQL backend)
    └── lakehouse/                  # Unmanaged warehouse models, SQL services, UI & API
```

## Setup & Runbook

1. **Prerequisites:** Python 3.12+, Docker Desktop, Git.
2. **Environment variables:**
   ```bash
   cp .env.example .env
   ```
3. **Python virtual environment:**
   ```bash
   python -m venv .venv
   # Windows (Git Bash): source .venv/Scripts/activate
   # Windows (PowerShell): .\.venv\Scripts\Activate.ps1
   # macOS/Linux: source .venv/bin/activate
   pip install -r requirements.txt
   ```
4. **Start infrastructure (Docker Desktop must be running):**
   ```bash
   docker compose up -d
   docker compose ps
   ```
5. **Start streaming ingestion (two terminals):**
   ```bash
   python ingestion/producer.py
   python ingestion/consumer.py
   ```
6. **Trigger batch candles in Airflow:**
   - Open `http://localhost:8080` (login: `airflow` / `airflow`).
   - Unpause and trigger the `daily_candles` DAG.
7. **Run dbt models & data quality tests:**
   ```bash
   cd dbt
   dbt run --profiles-dir .
   dbt test --profiles-dir .
   cd ..
   ```
8. **Run Django migrations & launch the Django dashboard:**
   ```bash
   python dashboard/manage.py migrate
   python dashboard/manage.py runserver
   ```
   Open `http://127.0.0.1:8000/`.

### Multi-Currency Support

- **Configurable Pairs (`CRYPTO_PAIRS`):** Both [producer.py](ingestion/producer.py) and [daily_candles_dag.py](airflow/dags/daily_candles_dag.py) read `CRYPTO_PAIRS` from `.env` (defaulting to `BTC-USD,ETH-USD,SOL-USD,BTC-EUR,ETH-EUR,BTC-GBP,XRP-USD,ADA-USD,DOGE-USD`).
- **Quote Filtering & Live FX Conversion:** Filter pairs by quote currency (`USD`, `EUR`, `GBP`) and convert dashboard prices/notional values across `Native Quote`, `USD`, `EUR`, `GBP`, `INR`, and `JPY` using Coinbase's public exchange-rates API.
- **Multi-Currency Comparison:** Compare up to 5 pairs side-by-side on a normalized `%` change chart and inspect all tracked pairs in the overview table.

### Django Pages & Endpoints

For a detailed walkthrough of every tab, chart, filter, and badge, see the [User & Navigation Guide](docs/USER_GUIDE.md).

- `/` — **Overview** (live price card, multi-pair normalized comparison, multi-currency market table with 14d sparklines, pipeline & QA snapshot)
- `/live/` — **Live Stream** (real-time price chart with Postgres Stream vs Coinbase Spot toggle, pause/poll controls, and recent streamed trades)
- `/analytics/` — **Analytics & OHLC** (350-day historical candlestick + volume chart with zoom/hourly toggle, multi-pair normalized performance, and ingest vs official volume history)
- `/pipeline/` — **Pipeline & QA** (`raw_trades`, `raw_candles`, `fact_trades`, reconciliation health score, reconciliation audit table, and JSON API / Admin links)
- `/api/health/` — PostgreSQL connectivity and row counts across raw & analytics tables
- `/api/live/?pair=BTC-USD&currency=NATIVE&source=auto` — Real-time price tick and stream points from `public.raw_trades` with Coinbase spot ticker fallback
- `/api/candles/?pair=BTC-USD&days=350&currency=NATIVE` — Historical daily OHLCV candles from `analytics.stg_candles`
- `/api/currencies/` — Supported display currencies, active quote currencies, and live Coinbase FX rates
- `/api/pairs/?quote=ALL` — Available trading pairs (optionally filtered by quote currency)
- `/api/overview/?quote=ALL&currency=NATIVE` — Multi-pair market overview across all tracked currencies
- `/api/ohlc/?pair=BTC-USD&currency=NATIVE` — Hourly OHLC series (with optional FX conversion)
- `/api/reconciliation/?pair=BTC-USD` — Stream vs official candle reconciliation
- `/api/daily-volume/?pair=BTC-USD&currency=NATIVE` — Daily streamed volume
- `/admin/` — Django Admin (read-only views for `analytics.dim_pair` and `analytics.fact_trades`)

## Tradeoffs & Decisions

- **Why ELT, not ETL?** Raw trades and raw candles land append-only in `public.raw_*` without pre-cleaning. Deduplication and filtering happen in dbt (`stg_trades`, `stg_candles`), so transformation bugs can be fixed by re-running dbt without re-fetching source data.
- **Why PostgreSQL, not DuckDB?** PostgreSQL is client-server, allowing the Kafka consumer, Airflow DAG, dbt, and Django to read and write concurrently without single-writer file locks. At massive analytical scale, a columnar warehouse (Snowflake/BigQuery) would win; swapping `dbt-postgres` for `dbt-snowflake` is straightforward.
- **Why Kafka on a single machine?** Demonstrates the durable event-log streaming pattern cleanly; `ingestion/consumer.py` already supports configurable `CONSUMER_BATCH_SIZE` commits, while production would use managed Kafka (MSK / Confluent Cloud) with `confluent-kafka`.
- **Why Django + PostgreSQL?** Replaces a lightweight prototyping UI with a structured web framework, parameterized PostgreSQL queries, JSON API endpoints, unmanaged mart models, and testable views.

## Production Readiness Roadmap

This project runs locally for portfolio and learning use. To promote it to a **production stage**, the following changes are required:

### Already Implemented Locally
- Composite Postgres indexes on `raw_trades (product_id, event_time DESC)` and `raw_candles (product_id, candle_time DESC)` (`ingestion/consumer.py`, `airflow/dags/daily_candles_dag.py`).
- Batched PostgreSQL inserts (`execute_values` in the Airflow DAG) and configurable `CONSUMER_BATCH_SIZE` commits in `ingestion/consumer.py`.
- GitHub Actions CI (`ruff` lint + ingestion & Django unit tests).

### Required Before Going to Production
- **Warehouse & Scaling:** Swap local PostgreSQL for managed RDS / Cloud SQL (env vars only), add a dbt `post-hook` index on `analytics.fact_trades (product_id, event_time DESC)`, and migrate analytics to Snowflake or BigQuery (via `dbt-snowflake` / `dbt-bigquery`) if query volume grows to OLAP scale.
- **Streaming Reliability:** Replace single-node Kafka + `kafka-python` with a multi-broker managed cluster (AWS MSK / Confluent Cloud, replication factor ≥ 3) using `confluent-kafka`, and open one WebSocket connection per `product_id` as Coinbase recommends for high-throughput feeds.
- **Automated Orchestration:** Build a custom Airflow Docker image with `dbt-postgres` installed (or use Astronomer Cosmos) so `daily_candles` automatically triggers `dbt run` and `dbt test` without manual execution.
- **Django App Hardening:** Disable `DJANGO_DEBUG=false`, set a strong `DJANGO_SECRET_KEY`, lock down `DJANGO_ALLOWED_HOSTS`, serve via Gunicorn/Uvicorn behind Nginx/TLS instead of `manage.py runserver`, and serve static assets (`logo.jpg`, admin CSS) via `collectstatic` + WhiteNoise or a CDN.
- **Observability & Alerting:** Add Prometheus + Grafana metrics (Kafka consumer lag, WebSocket reconnects, sequence gaps), `dbt source freshness` checks, and automated alerts (Slack/PagerDuty) when `dbt test` or Airflow tasks fail.
