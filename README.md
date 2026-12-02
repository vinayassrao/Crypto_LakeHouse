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
├── docker-compose.yml              # Kafka, warehouse Postgres, Airflow Postgres, Airflow, Dashboard
├── pyproject.toml                  # Ruff lint & import-sorting rules
├── requirements.txt                # Pinned Python dependencies
├── .env.example                    # Environment variable template
├── docs/
│   ├── USER_GUIDE.md               # Beginner zero-to-run setup & UI navigation guide
│   ├── INTERVIEW_GUIDE.md          # Zero-to-hero code walkthrough, screenshots & interview Q&A
│   └── images/                     # Live dashboard & /metrics/ screenshots
├── ingestion/
│   ├── db.py                       # Shared psycopg2 warehouse helper
│   ├── producer.py                 # Coinbase WebSocket -> Kafka (with sequence-gap logging)
│   └── consumer.py                 # Kafka -> Postgres public.raw_trades
├── airflow/
│   ├── Dockerfile                  # Custom Airflow 2.9 image with dbt-postgres
│   └── dags/
│       ├── alerting.py             # Optional webhook failure callback
│       ├── daily_candles_dag.py    # Daily Coinbase REST candles -> triggers dbt_transform
│       └── dbt_run_dag.py          # Automated dbt run + dbt test DAG
├── dbt/
│   ├── dbt_project.yml
│   ├── profiles.yml                # Targets warehouse.analytics
│   └── models/
│       ├── schema.yml              # dbt data quality tests
│       ├── staging/                # stg_trades, stg_candles (views) + source freshness
│       └── marts/                  # dim_pair, fact_trades, agg_hourly_ohlc,
│                                   # agg_daily_volume, reconciliation (tables + indexes)
└── dashboard/
    ├── Dockerfile                  # Gunicorn + WhiteNoise production web image
    ├── manage.py
    ├── config/                     # Django settings & URL routing (PostgreSQL backend)
    └── lakehouse/                  # Unmanaged warehouse models, SQL services, UI, API & /metrics/
```

## Setup & Runbook

1. **Prerequisites:** Python 3.12+, Docker Desktop, Git.
2. **Download & enter the project:**
   ```bash
   git clone https://github.com/vinayassrao/Crypto_LakeHouse.git
   cd Crypto_LakeHouse
   ```
3. **Environment variables:**
   ```bash
   cp .env.example .env
   ```
4. **Python virtual environment:**
   ```bash
   python -m venv .venv
   # Windows (Git Bash): source .venv/Scripts/activate
   # Windows (PowerShell): .\.venv\Scripts\Activate.ps1
   # macOS/Linux: source .venv/bin/activate
   pip install -r requirements.txt
   ```
5. **Start infrastructure (Docker Desktop must be running):**
   ```bash
   # Fresh machine without local PostgreSQL on port 5432:
   docker compose --profile docker-postgres --profile web up -d
   # Or if host PostgreSQL already uses port 5432:
   docker compose --profile web up -d
   docker compose --profile web ps
   ```
6. **Start streaming ingestion (two terminals, with `.venv` activated in both):**
   ```bash
   python ingestion/producer.py
   python ingestion/consumer.py
   ```
7. **Batch candles & dbt in Airflow:**
   - Open `http://localhost:8080` (login: `airflow` / `airflow`).
   - Both `daily_candles` and `dbt_transform` are enabled automatically (`daily_candles` triggers `dbt_transform`).
8. **Run dbt models & data quality tests manually (optional):**
   ```bash
   cd dbt
   dbt run --profiles-dir .
   dbt test --profiles-dir .
   cd ..
   ```
9. **Open the Dashboard:**
   - Docker dashboard is already running on `http://127.0.0.1:8000/`.
   - Or run locally during development: `python dashboard/manage.py migrate && python dashboard/manage.py runserver`.

### Multi-Currency Support

- **Configurable Pairs (`CRYPTO_PAIRS`):** Both [producer.py](ingestion/producer.py) and [daily_candles_dag.py](airflow/dags/daily_candles_dag.py) read `CRYPTO_PAIRS` from `.env` (defaulting to `BTC-USD,ETH-USD,SOL-USD,BTC-EUR,ETH-EUR,BTC-GBP,XRP-USD,ADA-USD,DOGE-USD`).
- **Quote Filtering & Live FX Conversion:** Filter pairs by quote currency (`USD`, `EUR`, `GBP`) and convert dashboard prices/notional values across `Native Quote`, `USD`, `EUR`, `GBP`, `INR`, and `JPY` using Coinbase's public exchange-rates API.
- **Multi-Currency Comparison:** Compare up to 5 pairs side-by-side on a normalized `%` change chart and inspect all tracked pairs in the overview table.

### Django Pages & Endpoints

For a complete beginner setup from scratch and tab-by-tab guide, see the [Beginner's Complete Setup & User Guide](docs/USER_GUIDE.md). For a deep file-by-file code explanation, architecture decisions, screenshots, and Q&A, see the [Zero-to-Hero Code & Interview Guide](docs/INTERVIEW_GUIDE.md).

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
- `/metrics/` — Prometheus text exposition metrics (`lakehouse_db_up`, row counts, reconciliation OK ratio)
- `/admin/` — Django Admin (read-only views for `analytics.dim_pair` and `analytics.fact_trades`)

## Tradeoffs & Decisions

- **Why ELT, not ETL?** Raw trades and raw candles land append-only in `public.raw_*` without pre-cleaning. Deduplication and filtering happen in dbt (`stg_trades`, `stg_candles`), so transformation bugs can be fixed by re-running dbt without re-fetching source data.
- **Why PostgreSQL, not DuckDB?** PostgreSQL is client-server, allowing the Kafka consumer, Airflow DAG, dbt, and Django to read and write concurrently without single-writer file locks. At massive analytical scale, a columnar warehouse (Snowflake/BigQuery) would win; swapping `dbt-postgres` for `dbt-snowflake` is straightforward.
- **Why Kafka on a single machine?** Demonstrates the durable event-log streaming pattern cleanly; `ingestion/consumer.py` already supports configurable `CONSUMER_BATCH_SIZE` commits, while production would use managed Kafka (MSK / Confluent Cloud) with `confluent-kafka`.
- **Why Django + PostgreSQL?** Replaces a lightweight prototyping UI with a structured web framework, parameterized PostgreSQL queries, JSON API endpoints, unmanaged mart models, and testable views.

## Production Readiness Roadmap

This project supports local development by default and includes production hardening foundations:

### Implemented
- **Warehouse Indexes & Freshness:** Composite Postgres indexes on `raw_trades (product_id, event_time DESC)`, `raw_candles (product_id, candle_time DESC)`, `analytics.fact_trades (product_id, event_time DESC)`, and `analytics.agg_hourly_ohlc (product_id, hour DESC)` (via dbt `post_hook`), plus `dbt source freshness` thresholds in `dbt/models/staging/sources.yml`.
- **Automated Orchestration & Alerting:** Custom `airflow/Dockerfile` with `dbt-postgres`, `daily_candles` triggering `dbt_transform` (`dbt run && dbt test`), and `ALERT_WEBHOOK_URL` failure callbacks in `airflow/dags/alerting.py`.
- **Streaming Resilience:** Batched DB inserts (`execute_values`, `CONSUMER_BATCH_SIZE`), `WS_MODE=single|per_pair` dedicated WebSocket workers, Kafka `acks`/`retries`, and `SIGTERM` graceful shutdown.
- **Django Production Serving & Observability:** `dashboard/Dockerfile` with `gunicorn` + `WhiteNoise`, HTTPS/cookie hardening when `DJANGO_DEBUG=false`, optional `dashboard` Compose profile (`docker compose --profile web up -d`), and `/metrics/` Prometheus exposition endpoint.
- **CI:** GitHub Actions running `ruff`, ingestion unit tests, and Django tests.

### Cloud / Infrastructure Upgrades Needed for Full Production
- **Managed Cloud Services:** Swap local Postgres for managed RDS / Cloud SQL (or Snowflake/BigQuery via dbt adapter swap at OLAP scale) and single-broker Kafka for multi-broker managed Kafka (MSK / Confluent Cloud) with `confluent-kafka`.
- **External Monitoring & Secrets:** Point Prometheus + Grafana at `/metrics/`, set `ALERT_WEBHOOK_URL` to Slack/PagerDuty, and manage secrets via a vault/cloud secret manager.
