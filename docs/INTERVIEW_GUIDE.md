# Crypto Lakehouse — Zero-to-Hero Code Walkthrough & Interview Guide

This document teaches everything behind **Crypto Market Data Lakehouse** from first principles (even if you have never used Kafka, Airflow, dbt, Docker, or Django before), walks file-by-file through every design choice, shows how the live UI works with real screenshots, and prepares you with technical interview questions and answers.

---

## 1. Zero-Knowledge Technology Primer (Start Here)

If these tools are new to you, read this table first — it explains what problem each piece solves in plain language.

| Tool / Concept | What It Is (Beginner Definition) | Role in This Project |
|---|---|---|
| **REST API vs WebSocket** | REST is request-response (you ask Coinbase once and get an answer). WebSocket is an open two-way pipe where Coinbase pushes every trade millisecond-by-millisecond. | Batch backfill (`daily_candles_dag.py`) + live FX/spot fallback use **REST**; live trade ingestion (`producer.py`) uses **WebSocket**. |
| **Apache Kafka** | A durable, high-throughput message queue (append-only event log). Producers write events to a **topic**; Consumers read at their own pace without losing messages if Postgres restarts. | Buffers raw Coinbase trades on topic `trades.raw` (`ingestion/producer.py` → `ingestion/consumer.py`). |
| **PostgreSQL** | Relational SQL database storing structured tables and supporting schemas (`public` vs `analytics`), window functions, and B-tree indexes. | Stores raw landing tables (`public.raw_trades`, `public.raw_candles`) and transformed marts (`analytics.*`). |
| **Data Lakehouse Layers (Bronze / Silver / Gold)** | **Bronze (`public.*`):** exact raw immutable captures. **Silver (`stg_*`):** cleaned & deduplicated views. **Gold (`dim_*`, `fact_*`, `agg_*`, `reconciliation`):** business-ready tables. | Implemented cleanly across PostgreSQL + dbt in `dbt/models/`. |
| **dbt (data build tool)** | SQL-first transformation engine. You write `SELECT` statements; dbt builds views/tables, enforces schema tests (`not_null`, `unique`), checks source freshness, and runs index hooks. | Transforms `public.raw_*` into `analytics.*` (`dbt/models/staging/` & `dbt/models/marts/`). |
| **Apache Airflow** | Workflow orchestrator that runs scheduled jobs (`DAGs`) on cron schedules, retries failures automatically, and triggers downstream jobs or alerts. | Runs `daily_candles` daily and triggers `dbt_transform` (`airflow/dags/`). |
| **Django** | Python web framework built on MVT (**Model–View–Template**): URL routing directs requests to Python Views, which fetch data and render HTML Templates or JSON APIs. | Serves the 4-tab web dashboard, 10 JSON endpoints, `/admin/`, and `/metrics/` (`dashboard/`). |
| **Gunicorn & WhiteNoise** | Django's `runserver` is single-process dev-only. **Gunicorn** runs multiple production worker processes; **WhiteNoise** serves compressed static assets (`logo.jpg`, admin CSS) directly in Python without needing a separate static Nginx bucket. | Packaged inside `dashboard/Dockerfile` and `dashboard/config/settings.py`. |
| **Prometheus (`/metrics/`)** | Time-series monitoring system that periodically scrapes plain-text `metric_name value` counters/gauges over HTTP. | Exposed at `GET /metrics/` in `dashboard/lakehouse/views.py`. |
| **Docker & Compose** | Containers package an app and all its dependencies identically on any OS; `docker-compose.yml` wires multi-container networks and volumes together. | Runs `kafka`, `airflow-db`, `airflow`, optional `warehouse`, and `dashboard`. |

---

## 2. Architecture & Data Flow Overview

```text
Coinbase WebSocket ──real-time──▶ ingestion/producer.py ──▶ Kafka (trades.raw) ──▶ ingestion/consumer.py ──▶ public.raw_trades
                                                                                                                  │
Coinbase REST ◀──daily (Airflow)── daily_candles_dag.py ────────────────────────────────────────────────▶ public.raw_candles
                                        │                                                                         │
                                        └─ triggers ─▶ dbt_transform (dbt run && dbt test) ◀──────────────────────┘
                                                               │
                                                               ▼
                                                    analytics.* marts (PostgreSQL)
                                                               │
                                                               ▼
                                      Django + Gunicorn + WhiteNoise (dashboard/)
                                        ├── Web UI (/, /live/, /analytics/, /pipeline/)
                                        ├── JSON APIs (/api/*/) & /admin/
                                        └── Prometheus /metrics/
```

**Why both Streaming (Kafka) and Batch (Airflow)?**
This is a classic **Lambda-style reconciliation pattern**:
- WebSocket connections can occasionally drop or miss a trade during network blips.
- Daily Coinbase REST candles represent the exchange's **official source of truth** for each 24-hour UTC window.
- Comparing our locally streamed volume (`stg_trades`) against official candles (`stg_candles`) in `analytics.reconciliation` proves whether our real-time pipeline missed data.

---

## 3. How the Application Works (With Real Screenshots)

### Overview (`/`) — Benchmark Comparison, Live Ticker & Health Snapshot
![Overview Page](images/overview.png)

- **Hero Card (Left):**
  - Displays the latest price (`get_live_stream_snapshot`) in your selected FX currency (`USD`, `EUR`, `GBP`, `INR`, `JPY`, or `Native`).
  - Defaults to `Postgres Stream` (`source=auto`) when live trades exist in `public.raw_trades`, and automatically falls back to Coinbase's public spot ticker when the stream hasn't received recent ticks.
  - Plots a **14-day normalized `%` return chart** (`0%` at day 1) via Chart.js (`overview.html`, `fill: false`), placing your chosen **Base Asset** first (`idx === 0` in terracotta) ahead of major market benchmarks (`BTC-USD`, `ETH-USD`, `SOL-USD`) so `$60,000` Bitcoin and `$0.15` Cardano share one readable percentage axis.
- **Right Column:**
  - **Multi-Currency Market Overview:** Renders sparklines and 24h changes (`get_multi_pair_overview`). Clicking any pair switches `?pair=...` globally across every tab.
  - **Pipeline & Reconciliation Snapshot:** Shows live counts (`raw_trades`, `raw_candles`, `fact_trades`) and the newest reconciliation statuses.

### Live Stream (`/live/`) — Sub-Second WebSocket Feedback
![Live Stream Page](images/live_stream.png)

- Polls `/api/live/?pair=...&currency=...&source=...` on a configurable timer (`2s`, `5s`, `10s`) using JavaScript `AbortController` so rapid source switches or pause clicks cancel stale in-flight requests cleanly.
- Updates the Chart.js area graph smoothly in-place via `.update()` rather than reloading the page.
- Lists recent individual trades from `analytics.fact_trades` on the right.

### Analytics & OHLC (`/analytics/`) — Bounded Candlesticks & Zoom Independence
![Analytics and OHLC Page](images/analytics_ohlc.png)

- **Custom Candlesticks in Chart.js:** Chart.js does not include financial candlesticks out of the box, so `analytics.html` combines floating bar arrays (`[open, close]`) with a lightweight custom plugin (`wickLinesPlugin`) that draws high-low wicks inside `ctx.clip()` on `chart.chartArea`.
- **Preventing Wick Overflow:** `computeCandleBounds()` computes `[min(low), max(high)]` across all visible candles with `6%` Y-axis padding (`min` / `max` bounds) instead of relying solely on bar `[open, close]` bounds—so extreme wicks stay cleanly inside the chart gridlines.
- **Scoped In-Place Refresh:** Switching `1W / 1M / 1Y / ALL` or toggling `Hourly OHLC` fetches `/api/candles/` or `/api/ohlc/` and updates **only** the candlestick + volume subplot while preserving Chart.js animations and leaving sibling cards untouched.

### Pipeline & QA (`/pipeline/`) — Data Quality Audit & API Access
![Pipeline and QA Page](images/pipeline_qa.png)

- Tracks Bronze (`raw_trades`, `raw_candles`) vs Gold (`fact_trades`) row counts and reconciliation health (`OK %`).
- **`Stream vs Official Candles Reconciliation` Table:** Shows why badges behave the way they do:
  - `NO_STREAM_DATA` (gray): Official candle exists, but `producer.py`/`consumer.py` were not running that day (`3,201` historical days in this dataset).
  - `DIVERGENT` (terracotta): Live streaming ran for part of the UTC day (`> 50%` volume difference vs full 24h exchange volume).
  - `OK` (green): Full-day continuous streaming within `50%` of exchange volume.

### Prometheus Exposition (`/metrics/`)
![Prometheus Metrics Endpoint](images/metrics.png)

- Emits standard Prometheus plain-text gauges (`Content-Type: text/plain; version=0.0.4; charset=utf-8`) computed in `get_prometheus_metrics()` (`dashboard/lakehouse/services.py`): `lakehouse_db_up`, row totals (`raw_trades`, `raw_candles`, `fact_trades`), `lakehouse_reconciliation_ok_ratio`, and per-status counts.

---

## 4. File-by-File Code Walkthrough

### A. Real-Time Ingestion (`ingestion/`)
- **[`ingestion/settings.py`](../ingestion/settings.py):** Normalizes `CRYPTO_PAIRS` via `parse_pairs()` (uppercase, trimmed, deduplicated), reads `WS_MODE` (`single` or `per_pair`), `PRODUCER_ACKS` (`all`), `PRODUCER_RETRIES` (`5`), and `BATCH_COMMIT_SIZE`.
- **[`ingestion/db.py`](../ingestion/db.py):** Loads `.env` and provides `get_conn()` using `psycopg2` so `producer`/`consumer` scripts share database connection logic without Django overhead.
- **[`ingestion/producer.py`](../ingestion/producer.py):**
  - `SequenceTracker`: Uses `threading.Lock` to track the highest Coinbase WebSocket `sequence` seen per `product_id`, logging warnings on gaps (`seq - prev - 1 > 0`) or duplicates/out-of-order frames (`< 0`).
  - `build_pair_groups()`: Groups all pairs into one socket (`WS_MODE=single`) or spawns one isolated worker thread per pair (`WS_MODE=per_pair`).
  - `main()` + `run_worker()`: Registers `SIGINT`/`SIGTERM` handlers using `threading.Event` and tracks open sockets in `active_sockets` so shutdown closes quiet WebSockets cleanly and flushes/closes `KafkaProducer`.
- **[`ingestion/consumer.py`](../ingestion/consumer.py):**
  - Idempotently creates `public.raw_trades` and composite index `idx_raw_trades_product_time (product_id, event_time DESC)` on startup (`ensure_raw_trades_table`).
  - Validates JSON types (`parse_trade_record`), logs and skips malformed payloads instead of crashing, and batches SQL commits by `BATCH_COMMIT_SIZE` (committing remaining rows safely in `finally:`).

### B. Batch Orchestration & Alerting (`airflow/`)
- **[`airflow/Dockerfile`](../airflow/Dockerfile):** Extends `apache/airflow:2.9.0` with `dbt-postgres` so Airflow workers execute dbt locally inside containers.
- **[`airflow/dags/alerting.py`](../airflow/dags/alerting.py):** `notify_failure(context)` posts a Slack/Discord/webhook JSON alert when `ALERT_WEBHOOK_URL` is configured, logging only `type(exc).__name__` on HTTP failures so secret webhook tokens cannot leak into Airflow logs.
- **[`airflow/dags/daily_candles_dag.py`](../airflow/dags/daily_candles_dag.py):** Fetches 350 days of Coinbase REST candles (`granularity=86400`), bulk-inserts with `psycopg2.extras.execute_values` (creating `idx_raw_candles_product_time`), sleeps `1s` between pairs to respect exchange rate limits, and triggers `dbt_transform` via `TriggerDagRunOperator`. Sets `is_paused_upon_creation=False` so fresh Docker deployments run automatically without manual UI unpausing.
- **[`airflow/dags/dbt_run_dag.py`](../airflow/dags/dbt_run_dag.py):** Unpaused by default (`is_paused_upon_creation=False`), runs `dbt run --profiles-dir . >> dbt test --profiles-dir .` on `/opt/airflow/dbt`.

### C. dbt Transformation Layer (`dbt/`)
- **[`dbt/profiles.yml`](../dbt/profiles.yml):** Targets schema `analytics` via env vars (`PG_HOST` defaults to `localhost` on host, overridden to `host.docker.internal` inside Compose).
- **[`dbt/models/staging/sources.yml`](../dbt/models/staging/sources.yml):** Declares `public.raw_trades` and `public.raw_candles` with `loaded_at_field: ingested_at` and `dbt source freshness` thresholds (`warn_after` / `error_after`).
- **[`dbt/models/staging/stg_trades.sql`](../dbt/models/staging/stg_trades.sql) & [`stg_candles.sql`](../dbt/models/staging/stg_candles.sql):** Materialized as views; apply `ROW_NUMBER() OVER (PARTITION BY ...)` to eliminate duplicate Kafka deliveries or repeated daily candle fetches, plus filters (`price > 0`, `size > 0`, `volume >= 0`).
- **[`dbt/models/marts/fact_trades.sql`](../dbt/models/marts/fact_trades.sql) & [`agg_hourly_ohlc.sql`](../dbt/models/marts/agg_hourly_ohlc.sql):** Materialized as tables with `post_hook` creating composite indexes `(product_id, event_time DESC)` and `(product_id, hour DESC)` directly after dbt recreates each table.
- **[`dbt/models/marts/reconciliation.sql`](../dbt/models/marts/reconciliation.sql):** Left-joins `stg_candles` against aggregated `stg_trades` volume by `(product_id, day)` to classify `NO_STREAM_DATA`, `DIVERGENT`, or `OK`.
- **[`dbt/models/schema.yml`](../dbt/models/schema.yml):** Runs 13 automated `not_null`, `unique`, and `accepted_values` tests.

### D. Django Web Layer & Clean Separation (`dashboard/`)
The Django app follows clean **SOLID separation** across five modules inside `dashboard/lakehouse/`:
1. **[`models.py`](../dashboard/lakehouse/models.py) & [`admin.py`](../dashboard/lakehouse/admin.py):** Define `managed = False` models (`DimPair`, `FactTrade`) pointing to `"analytics"."dim_pair"` and `"analytics"."fact_trades"`, giving Django Admin read-only visibility without letting Django migrations overwrite dbt-owned tables.
2. **[`currency.py`](../dashboard/lakehouse/currency.py):** Pure domain helpers for pair parsing, currency symbols, live Coinbase FX rate fetching with a thread-safe 5-minute TTL cache (`_FX_LOCK`), and **USD-pivot conversion** (`convert_amount`: converts `source -> USD -> target` so any quote currency like `EUR` or `GBP` converts to `INR`, `JPY`, etc.).
3. **[`repository.py`](../dashboard/lakehouse/repository.py):** Isolated PostgreSQL SQL layer. Enforces an explicit table allowlist (`ALLOWED_COUNT_TABLES`) in `safe_count()`, uses parameterized `%s` queries cleanly, and returns empty lists/status dictionaries when Postgres is unreachable so the UI shows a friendly banner instead of HTTP 500.
4. **[`services.py`](../dashboard/lakehouse/services.py):** Combines repository rows, live Coinbase ticker fallback, FX conversion, normalized `%` calculation, and Prometheus exposition formatting (`get_prometheus_metrics`).
5. **[`views.py`](../dashboard/lakehouse/views.py) & [`urls.py`](../dashboard/lakehouse/urls.py):** Parse/clamp query inputs (`_parse_int_param`, `_selected_compare_pairs` putting `primary_pair` first ahead of benchmarks), render templates, and expose JSON APIs + `/metrics/`.
6. **[`dashboard/config/settings.py`](../dashboard/config/settings.py) & [`dashboard/Dockerfile`](../dashboard/Dockerfile):** Configure WhiteNoise (`CompressedStaticFilesStorage`), `DJANGO_DB_ENGINE=sqlite` override for DB-free unit tests in CI, Gunicorn worker serving, and HTTPS/cookie security flags when `DJANGO_DEBUG=false`.

### E. Linting, Testing & CI (`.github/workflows/ci.yml`, `pyproject.toml`)
- **[`pyproject.toml`](../pyproject.toml):** Sets `[tool.ruff.lint.isort]` `known-third-party = ["airflow"]` and `known-first-party = ["alerting"]`.
  - *Why this was needed:* Running `ruff check` from the repo root treats the local `./airflow/` folder as a first-party namespace package while `airflow.operators.*` resolves as third-party, causing `I001` mismatches between running inside vs. outside the repo folder. Pinning `known-third-party = ["airflow"]` makes CI (`ubuntu-latest`) and local runs agree 100%.
- **[`ingestion/tests.py`](../ingestion/tests.py) & [`dashboard/lakehouse/tests.py`](../dashboard/lakehouse/tests.py):** 16 fast unit/integration tests using mocks and SQLite so CI verifies everything cleanly in seconds with zero external services needed.

---

## 5. Design Decisions ("Why Did We Do What We Did?")

1. **Why use `managed = False` in Django alongside dbt instead of Django ORM migrations?**
   dbt owns the lifecycle (`DROP/CREATE` or `CREATE TABLE AS`) of `analytics.*` tables and recreates indexes via `post_hook`. If Django managed migrations for `analytics.fact_trades`, Django and dbt would conflict over DDL ownership. Keeping `managed = False` gives read-only Admin browsing while parameterized SQL in `repository.py` handles analytical queries efficiently.
2. **Why deduplicate in `dbt` (`ROW_NUMBER()`) instead of complex exactly-once transactions in Kafka?**
   Kafka + `kafka-python` gives simple, high-throughput **at-least-once** delivery (`PRODUCER_ACKS=all`, `retries=5`). Handling duplicates downstream via idempotent `ROW_NUMBER() OVER (PARTITION BY trade_id ORDER BY ingested_at)` in `stg_trades.sql` keeps the Python consumer lightweight and recovers cleanly even after crash restarts or offset replays.
3. **Why does `AggHourlyOhlc` use `(array_agg(price ORDER BY event_time ASC))[1]` in SQL?**
   PostgreSQL has no built-in `FIRST()` / `LAST()` aggregate like Snowflake or DuckDB. Ordering inside `array_agg(...)[1]` computes true chronological Open and Close prices inside a single `GROUP BY` scan without needing a second CTE or window join.
4. **Why isolate `warehouse` under `profiles: ["docker-postgres"]` and `dashboard` under `profiles: ["web"]` in `docker-compose.yml`?**
   Developers running PostgreSQL locally on port `5432` would hit an immediate port collision if `docker compose up -d` unconditionally launched a second Postgres on `5432`. Profiles keep port `5432` conflict-free by default (`AIRFLOW_PG_HOST` / `WEB_PG_HOST` default to `host.docker.internal`), while fresh setups opt into Postgres cleanly via `--profile docker-postgres`.
5. **Why pivot FX conversion through USD (`convert_amount`)?**
   Coinbase's `/v2/exchange-rates?currency=USD` endpoint supplies rates from `USD` to every target fiat (`EUR`, `GBP`, `INR`, `JPY`). Converting `amount / rate[from] * rate[to]` computes any cross-currency pair (`BTC-EUR` displayed in `INR` or `GBP`) from one cached API call (`_FX_TTL_SECONDS = 300`).

---

## 6. Interview Questions & Strong Answers

### Data Engineering & Streaming
1. **Q: How does your pipeline guarantee data isn't lost or duplicated between Coinbase WebSocket and PostgreSQL?**
   - *A:* `producer.py` sets `acks="all"` and retries (`PRODUCER_RETRIES=5`) when publishing to Kafka, while `SequenceTracker` logs gaps if Coinbase sequence IDs skip during disconnects. `consumer.py` commits DB batches explicitly (`finally:` flushes pending rows on exit) and writes to Bronze `public.raw_trades`. Because at-least-once replay can produce duplicates, Silver `stg_trades.sql` deduplicates by `trade_id` via `ROW_NUMBER() OVER (PARTITION BY trade_id ORDER BY ingested_at) = 1`.

2. **Q: WebSocket connections occasionally silently miss trades during reconnects. How do you detect silent data loss?**
   - *A:* Two layers work together: `SequenceTracker` catches intra-session message gaps in real time, and `analytics.reconciliation` compares daily streamed volume against Coinbase's official REST 24-hour candles (`raw_candles`), flagging missing days as `NO_STREAM_DATA` and partial captures (`> 50%` gap) as `DIVERGENT`.

3. **Q: Why batch `execute_values` in `daily_candles_dag.py` and configurable `CONSUMER_BATCH_SIZE` in `consumer.py`?**
   - *A:* Inserting 350 candles one row per round trip creates unnecessary TCP/commit overhead; `execute_values` sends them in one bulk statement. Making `CONSUMER_BATCH_SIZE` configurable lets local demos see ticks immediately (`=1`) while higher-volume environments trade micro-latency for commit throughput.

### dbt & SQL Modeling
4. **Q: Why are `stg_trades` and `stg_candles` materialized as `view` while `fact_trades` and `reconciliation` are `table`?**
   - *A:* Staging models mainly rename, cast, and filter raw rows; materializing them as views avoids duplicating Bronze storage. Marts (`fact_trades`, `agg_hourly_ohlc`, `reconciliation`) perform window aggregations and cross-source joins queried repeatedly by the dashboard, so materializing them as indexed tables keeps UI latency sub-50ms.

5. **Q: When dbt rebuilds a table (`DROP/RENAME` or `CREATE TABLE AS`), existing manual indexes are lost. How did you solve that?**
   - *A:* By adding dbt `post_hook` statements inside `fact_trades.sql` and `agg_hourly_ohlc.sql` (`CREATE INDEX IF NOT EXISTS ... ON {{ this }} (product_id, event_time DESC)`), so indexes matching dashboard `WHERE product_id = %s ORDER BY ... DESC` queries are recreated automatically on every `dbt run`.

6. **Q: How does `dbt source freshness` fit into operations?**
   - *A:* Configured with `loaded_at_field: ingested_at` in `sources.yml`, it warns/errors if streaming stalls (`raw_trades` > 24h/168h) or batch loading fails (`raw_candles` > 48h/168h), catching upstream outages even when `dbt test` (schema null/uniqueness) still passes on stale data.

### Orchestration & Docker
7. **Q: Why did you build a custom `airflow/Dockerfile` instead of using stock `apache/airflow:2.9.0`?**
   - *A:* Stock `apache/airflow` does not ship with `dbt-postgres`, which previously forced manual host `dbt run` execution. Baking `dbt-postgres` into `crypto-lakehouse-airflow:2.9.0` lets `daily_candles` chain directly into `dbt_transform` (`TriggerDagRunOperator` → `dbt run >> dbt test`) inside the same stack.

8. **Q: What happens when a DAG task fails in Airflow?**
   - *A:* Every DAG sets `"on_failure_callback": notify_failure` (`alerting.py`), posting a structured failure message (`dag`, `task`, `run_id`, `error`) to `ALERT_WEBHOOK_URL` if configured, while avoiding logging raw webhook credentials on transport failure.

### Django Backend, Frontend & Production Hardening
9. **Q: How do you protect dynamic table-name queries like `safe_count()` from SQL injection?**
   - *A:* Schema/table identifiers cannot be bound via `%s` parameters in psycopg2, so `repository.py` checks every table name against an explicit `frozenset` allowlist (`ALLOWED_COUNT_TABLES`) before formatting the `SELECT COUNT(*)` string, while all filter values (`product_id`, timestamps, day limits) use parameterized `%s` bindings.

10. **Q: Why add `WhiteNoise` and `gunicorn` inside `dashboard/Dockerfile` instead of `manage.py runserver`?**
    - *A:* `runserver` is single-process, non-hardened, and insecure for production traffic. Gunicorn serves concurrent WSGI workers (`--workers 3`), while `WhiteNoiseMiddleware` + `CompressedStaticFilesStorage` serves pre-collected, gzipped/hashed assets (`/static/lakehouse/logo.jpg`, Django admin CSS) directly in container memory when `DJANGO_DEBUG=false`.

11. **Q: Why did Overview previously show a shaded orange area hanging from `0%` above the curves, and why did candlestick wicks sometimes clip past gridlines?**
    - *A:* Chart.js `fill: true` fills toward `y = 0`; when normalized returns went negative, the fill hung down from the top `0%` baseline. Setting `fill: false` fixed it cleanly. For candlesticks, auto-scaling `bar` charts only measures `[open, close]`, not custom `high/low` wicks drawn in `afterDatasetsDraw` — `computeCandleBounds()` calculates `[min(low), max(high)]` with 6% padding and clips wicks to `chartArea`.

12. **Q: How would you scale this from a single Docker Compose host to cloud production?**
    - *A:* Swap local Postgres for Amazon RDS / Cloud SQL (via env vars) or Snowflake/BigQuery (`dbt-snowflake`/`dbt-bigquery`) at OLAP scale; swap single-node Kafka + `kafka-python` for Confluent Cloud / AWS MSK + `confluent-kafka` with `WS_MODE=per_pair` horizontally sharded workers; point managed Prometheus + Grafana at `/metrics/`; and manage secrets via AWS Secrets Manager / Vault behind an HTTPS load balancer.
