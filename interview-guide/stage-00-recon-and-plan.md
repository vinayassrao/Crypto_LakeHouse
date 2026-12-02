# Stage 0 — Recon and Plan

This stage inventories the repository from scratch, verifies what services and screens run locally, selects the core files for deep study, plans all diagrams, and records open questions or environment gaps before writing Stages 1–10.

---

## 1. Repository Map & Folder Tree

Tracked repository files (`git ls-files`, excluding ignored runtime folders `.venv/`, `staticfiles/`, `dbt/target/`, `dbt/logs/`, `.ruff_cache/`):

```text
.
├── .env.example                                  # Local environment defaults template (15 lines)
├── .github/workflows/ci.yml                      # GitHub Actions CI: ruff + unittest + Django sqlite tests (26 lines)
├── .gitignore                                    # Ignores .env, .venv/, dbt artifacts, staticfiles/, dbt/.user.yml (18 lines)
├── CORRECTIONS.md                                # Early review notes from prior Streamlit draft (141 lines)
├── README.md                                     # Project overview, runbook, endpoints, production roadmap (170 lines)
├── docker-compose.yml                            # Multi-service orchestration: kafka, airflow-db, airflow, profiles (109 lines)
├── pyproject.toml                                # Ruff isort config for airflow vs alerting across CWDs (3 lines)
├── requirements.txt                              # Pinned Python dependencies (10 lines)
├── airflow/
│   ├── Dockerfile                                # apache/airflow:2.9.0 + dbt-postgres image (3 lines)
│   └── dags/
│       ├── alerting.py                           # Optional ALERT_WEBHOOK_URL failure callback (35 lines)
│       ├── daily_candles_dag.py                  # Daily Coinbase REST candles -> triggers dbt_transform (115 lines)
│       └── dbt_run_dag.py                        # Runs dbt run >> dbt test inside Airflow container (29 lines)
├── dbt/
│   ├── dbt_project.yml                           # Staging=view, marts=table configuration (14 lines)
│   ├── profiles.yml                              # Postgres target analytics schema via env vars (12 lines)
│   └── models/
│       ├── schema.yml                            # 13 schema/data quality tests (46 lines)
│       ├── staging/
│       │   ├── sources.yml                       # Source definitions + freshness thresholds (15 lines)
│       │   ├── stg_candles.sql                   # Deduplicated daily official candles view (23 lines)
│       │   └── stg_trades.sql                    # Deduplicated streamed trades view (23 lines)
│       └── marts/
│           ├── agg_daily_volume.sql              # Daily streamed volume aggregate table (10 lines)
│           ├── agg_hourly_ohlc.sql               # Hourly streamed OHLC bars + index post_hook (21 lines)
│           ├── dim_pair.sql                      # Distinct trading pair dimension table (10 lines)
│           ├── fact_trades.sql                   # Enriched trade fact table + index post_hook (21 lines)
│           └── reconciliation.sql                # Daily streamed vs official volume audit table (35 lines)
├── dashboard/
│   ├── Dockerfile                                # python:3.12-slim + collectstatic + migrate + gunicorn (18 lines)
│   ├── manage.py                                 # Django CLI entry point (22 lines)
│   ├── config/
│   │   ├── settings.py                           # Env-driven Postgres/SQLite switch, WhiteNoise, TLS flags (110 lines)
│   │   ├── urls.py                               # Root router: /admin/ + lakehouse app (7 lines)
│   │   ├── wsgi.py                               # WSGI entry point for Gunicorn (6 lines)
│   │   └── asgi.py                               # Default Django ASGI entry point (6 lines)
│   └── lakehouse/
│       ├── admin.py                              # Read-only DimPair & FactTrade admin classes (46 lines)
│       ├── apps.py                               # Django AppConfig (8 lines)
│       ├── currency.py                           # Pair parsing, FX cache, USD-pivot currency conversion (144 lines)
│       ├── market_feed.py                        # Public Coinbase REST ticker fallback client (32 lines)
│       ├── models.py                             # Unmanaged Django ORM mappings to analytics.* tables (50 lines)
│       ├── repository.py                         # Allowlisted counts & parameterized Postgres SQL queries (339 lines)
│       ├── services.py                           # Business orchestration, live snapshots, Prometheus text (432 lines)
│       ├── urls.py                               # 4 HTML tabs + 10 JSON endpoints + /metrics/ (23 lines)
│       ├── views.py                              # Input parsing, lead-pair comparison logic, HTTP handlers (459 lines)
│       ├── tests.py                              # 10 unit/view/API tests using mocks + SQLite (422 lines)
│       ├── templatetags/lakehouse_extras.py      # Price, volume, int, percentage, UTC filters (67 lines)
│       ├── static/lakehouse/logo.jpg             # Circular header & favicon logo asset
│       └── templates/lakehouse/
│           ├── base.html                         # Shared header, filter bar, Chart.js 4.4.4 CDN, CSS theme (358 lines)
│           ├── overview.html                     # Landing tab: ticker, normalized chart, market & QA tables (236 lines)
│           ├── live.html                         # Real-time streaming chart & recent streamed trades (222 lines)
│           ├── analytics.html                    # Candlestick/volume charts, multi-pair & ingest history (365 lines)
│           └── pipeline.html                     # KPI cards, reconciliation audit table, API/Admin card (95 lines)
├── docs/
│   ├── USER_GUIDE.md                             # Beginner setup runbook & UI guide (204 lines)
│   ├── INTERVIEW_GUIDE.md                        # Existing summary guide created earlier (194 lines)
│   └── images/*.png                              # 5 live captured UI & /metrics/ screenshots
├── ingestion/
│   ├── settings.py                               # Env config for pairs, Kafka, WS_MODE, batch size (33 lines)
│   ├── db.py                                     # Shared psycopg2 warehouse connection helper (18 lines)
│   ├── producer.py                               # Coinbase WS -> SequenceTracker -> KafkaProducer (204 lines)
│   ├── consumer.py                               # KafkaConsumer -> Postgres public.raw_trades (105 lines)
│   └── tests.py                                  # 6 unit tests covering ingestion + alerting payload (100 lines)
└── quality/expectations/.gitkeep                 # Empty placeholder directory (0 active test suites)
```

---

## 2. Entry Points, Stack, Config, Database & Architecture Summary

### Entry Points

- **Streaming Producer:** `ingestion/producer.py:160-204` (`main()`)
- **Streaming Consumer:** `ingestion/consumer.py:71-105` (`main()`)
- **Batch Extraction DAG:** `airflow/dags/daily_candles_dag.py:93-114` (`daily_candles`)
- **Automated dbt DAG:** `airflow/dags/dbt_run_dag.py:8-29` (`dbt_transform`)
- **Web App (Dev / Manage):** `dashboard/manage.py:1-22`
- **Web App (Docker / Gunicorn):** `dashboard/Dockerfile:18` referencing `dashboard/config/wsgi.py:1-6`

### Tech Stack & Pinned Libraries

- **Python Libraries (`requirements.txt:1-10`):** `kafka-python>=2.2.0`, `websocket-client>=1.7,<2`, `psycopg2-binary>=2.9,<3`, `requests>=2.31,<3`, `dbt-postgres>=1.8`, `django>=5.1,<6.1`, `python-dotenv>=1.0,<2`, `whitenoise>=6.7,<7`, `gunicorn>=22,<24`, `ruff>=0.6`.
- **Containers (`docker-compose.yml:1-109`):** `apache/kafka:3.8.0` (`docker-compose.yml:3`), `postgres:16` (`docker-compose.yml:19` & `37`), `apache/airflow:2.9.0` customized via `airflow/Dockerfile:1-3`, and `python:3.12-slim` customized via `dashboard/Dockerfile:1-18`.
- **Frontend:** Vanilla JS (`fetch`, `AbortController`) + Chart.js `4.4.4` loaded from jsDelivr CDN (`dashboard/lakehouse/templates/lakehouse/base.html:9`) + custom CSS variables (`dashboard/lakehouse/templates/lakehouse/base.html:11-280`).

### Configuration Files

- `.env.example:1-15`: `PG_HOST`, `PG_PORT`, `PG_DB`, `PG_USER`, `PG_PASSWORD`, `KAFKA_BOOTSTRAP_SERVERS`, `CRYPTO_PAIRS`, `WS_MODE`, `PRODUCER_ACKS`, `PRODUCER_RETRIES`, `CONSUMER_BATCH_SIZE`, `ALERT_WEBHOOK_URL`, `DJANGO_SECRET_KEY`, `DJANGO_DEBUG`, `DJANGO_ALLOWED_HOSTS`.
- `pyproject.toml:1-3`: Explicitly declares `airflow` third-party and `alerting` first-party for `ruff` isort checks.
- `.github/workflows/ci.yml:1-26`: Defines `lint-and-test` job on `ubuntu-latest` with Python `3.12`.
- `dbt/dbt_project.yml:1-14` & `dbt/profiles.yml:1-12`: Configure schemas and Postgres connection via `env_var(...)`.

### Database & External Services

- **Warehouse Database (`warehouse`, PostgreSQL):**
  - `public` schema (Bronze): `raw_trades` (`ingestion/consumer.py:18-31`) and `raw_candles` (`airflow/dags/daily_candles_dag.py:25-39`).
  - `analytics` schema (Silver views + Gold tables): `stg_trades` (`dbt/models/staging/stg_trades.sql:1-23`), `stg_candles` (`dbt/models/staging/stg_candles.sql:1-23`), `dim_pair` (`dbt/models/marts/dim_pair.sql:1-10`), `fact_trades` (`dbt/models/marts/fact_trades.sql:1-21`), `agg_hourly_ohlc` (`dbt/models/marts/agg_hourly_ohlc.sql:1-21`), `agg_daily_volume` (`dbt/models/marts/agg_daily_volume.sql:1-10`), and `reconciliation` (`dbt/models/marts/reconciliation.sql:1-35`).
- **Airflow Metadata DB:** Separate `postgres:16` service named `airflow-db` (`docker-compose.yml:36-49`).
- **CI Test DB Override:** SQLite in `dashboard/config/settings.py:65-71` when `DJANGO_DB_ENGINE=sqlite`.
- **External APIs:**
  - Coinbase Exchange WebSocket (`wss://ws-feed.exchange.coinbase.com`, `ingestion/settings.py:27`).
  - Coinbase REST Candles (`https://api.exchange.coinbase.com/products/{pair}/candles`, `airflow/dags/daily_candles_dag.py:67`).
  - Coinbase REST Ticker (`https://api.exchange.coinbase.com/products/{pair}/ticker`, `dashboard/lakehouse/market_feed.py:16`).
  - Coinbase FX Rates (`https://api.coinbase.com/v2/exchange-rates?currency=USD`, `dashboard/lakehouse/currency.py:98`).
  - Optional failure webhook (`ALERT_WEBHOOK_URL`, `airflow/dags/alerting.py:26-34`).

### How the UI Talks to the Backend

- **Server-Rendered Navigation & Global Filters:** `dashboard/lakehouse/templates/lakehouse/base.html:285-338` preserves `?pair=...&quote=...&currency=...` across `Overview`, `Live Stream`, `Analytics & OHLC`, and `Pipeline & QA` via a GET `<form>` and Django links.
- **In-Place JSON Polling & Zoom Calls:**
  - `dashboard/lakehouse/templates/lakehouse/overview.html:193-234` polls `/api/live/` every `3000ms` with `AbortController`.
  - `dashboard/lakehouse/templates/lakehouse/live.html:171-221` polls `/api/live/` every `2s`/`5s`/`10s` and updates recent trades & the Chart.js curve cleanly.
  - `dashboard/lakehouse/templates/lakehouse/analytics.html:243-348` calls `/api/candles/`, `/api/ohlc/`, and `/api/performance/` on button clicks (`1W/1M/1Y/ALL`, `Hourly OHLC`, `7D/30D/90D`) and updates single charts without reloading the page.

### Build, Test, and Deployment

- **CI (`.github/workflows/ci.yml:10-26`):** `pip install -r requirements.txt` -> `ruff check ingestion airflow dashboard` -> `python -m unittest discover -s ingestion -p "tests.py"` -> `DJANGO_DB_ENGINE=sqlite python dashboard/manage.py test lakehouse`. Latest commit `4a966ee` passed on GitHub Actions (run `46886735353`).
- **Deployment (`docker-compose.yml:1-109`):** `kafka` (`9092`), `airflow-db` (`5432` internal), `airflow` (`8080`), optional `warehouse` under `--profile docker-postgres`, and `dashboard` under `--profile web` (`8000`, Gunicorn 3 workers + WhiteNoise). Note: host `postgresql-x64-18` runs on `localhost:5432` and host `.venv` runs `ingestion/producer.py` + `ingestion/consumer.py`.

---

## 3. Running App Verification (Observed Screens & Features)

All 4 Docker Compose services (`kafka`, `airflow-db`, `airflow`, `dashboard`) were verified running on this machine during recon (`docker compose --profile web ps`):

| Route / Service | Live Status Observed | Visible Features & Data Flow |
|---|---|---|
| `/` (**Overview**) | Verified running (`HTTP 200`, `overview.png`) | Lead-pair live price + 24h `%` badge, `Postgres Stream` / `Coinbase Spot` toggle, `\|\| Pause`, 14d multi-pair normalized `%` line chart (`Base Asset` first), 6-pair market table with sparklines, Pipeline & QA snapshot (`raw_trades`, `raw_candles`, `fact_trades`, top alerts). |
| `/live/` (**Live Stream**) | Verified running (`HTTP 200`, `live_stream.png`) | Live price card, feed source status & UTC timestamp, `2s/5s/10s` poll selector, real-time ticking area chart, Recent Streamed Trades table. |
| `/analytics/` (**Analytics & OHLC**) | Verified running (`HTTP 200`, `analytics_ohlc.png`) | Bounded daily candlesticks (`1W`, `1M`, `1Y`, `ALL`) or `Hourly OHLC` toggle + volume subplot, Multi-Pair Normalized Performance (`7D/30D/90D`), Daily Volume Ingest History bar comparison (`Avg Official` vs `Avg Stream`). |
| `/pipeline/` (**Pipeline & QA**) | Verified running (`HTTP 200`, `pipeline_qa.png`) | 4 KPI cards (`raw_trades`, `raw_candles`, `fact_trades`, `Reconciliation Health`), `Stream vs Official Candles Reconciliation` table (`OK`, `DIVERGENT`, `NO_STREAM_DATA`), API links (`JSON` + `/metrics/` `PROM`), `Open Django Admin ↗`. |
| `/metrics/` (**Prometheus**) | Verified running (`HTTP 200`, `metrics.png`) | Plain-text `0.0.4` gauges for `lakehouse_db_up`, table row counts, `lakehouse_reconciliation_ok_ratio`, and per-status reconciliation totals. |
| `/admin/` (**Django Admin**) | Code inspected (`dashboard/lakehouse/admin.py:1-46`) | Read-only `DimPairAdmin` & `FactTradeAdmin`; behind Django Admin login screen. |
| `http://127.0.0.1:8080/` (**Airflow UI**) | Verified sign-in page (`HTTP 200`) | Registered DAGs `daily_candles` and `dbt_transform` (`is_paused = False`), verified running end-to-end via Docker `airflow dags list`. |

---

## 4. Proposed Guide Outline (Adapted to Crypto Lakehouse, Amended)

0. **Stage 1.5 — Architecture Verification & Diagram Sync (Pre-Stage 2 Gate):** Reverse-engineer live architecture from code before comparing against `README.md:9-25`, produce numbered diagram (`1`–`15`, arrows `A`–`Q`), and pause for approval so Stages 2–11 share one canonical diagram.
1. **Stage 1 — Zero-Knowledge Foundations:** Python envs (`.venv`), JSON, HTTP/REST vs WebSocket, Kafka topics/groups, PostgreSQL schemas & B-tree indexes, ELT Bronze/Silver/Gold + SQL window functions, Airflow DAGs, Django MVT + WSGI + WhiteNoise, Prometheus text exposition, Docker containers/profiles.
2. **Stage 2 — The Big Picture:** Non-engineer explanation, 60-second interview pitch, complete end-to-end click trace using Stage 1.5 box numbers and arrow letters.
3. **Stage 3 — Diagram Pack:** Mermaid `.mmd` sources + rendered PNGs in `interview-guide/assets/diagrams/` + whiteboard sketches (reusing Stage 1.5 diagram for 3b).
4. **Stage 4 — UI-to-Code Map:** Fresh captured screenshots in `interview-guide/assets/screens/` + element-by-element code lookup tables across all 4 tabs + `/metrics/`.
5. **Stage 5 — Line-by-Line Code Walkthrough:** Deep walkthroughs of the 14 core files below + self-test checkpoints.
6. **Stage 6 — Design Decisions & Better Alternatives:** `[From commits/docs]` vs `[Inferred]` trade-offs across ELT, SQLite CI switch, `managed = False` + parameterized SQL, USD-pivot FX, Docker profiles, and CI `pyproject.toml`.
7. **Stage 7 — Tools & Technologies:** Plain-English guides, common CLI commands, alternatives, and tool Q&As for Kafka, PostgreSQL, dbt, Airflow, Django, Gunicorn/WhiteNoise, Chart.js, Docker Compose, and Ruff.
8. **Stage 8 — Interview Question Bank (115+ Questions):** Grouped across all 9 required categories + 10 Stage 11 diagram questions with `file:line` citations, 30–90s spoken answers, and follow-ups.
9. **Stage 9 — Honest Weaknesses:** Read-only unauthenticated GET APIs without rate limits, SQL `INSERT` without DB-level `UNIQUE` before dbt dedup, single-broker Kafka / `kafka-python`, no browser E2E test in CI, empty `quality/expectations/`, hardcoded 3 benchmark comparison slots without UI picker.
10. **Stage 10 — Rapid Revision:** 20-fact cheat sheet, top-3 whiteboard sketches, alphabetical glossary, collected `[Inferred]` questions for author verification, plus initial PDF build.
11. **Stage 11 — Architecture Diagram Explained (`11-architecture-diagram-explained.md`), Consistency Audit & README Proposal:** Complete box-by-box and arrow-by-arrow code reference, evolution timeline, cross-stage consistency fix + PDF re-export, and proposed `README.md` diagram update awaiting approval.

---

## 5. Selected 14 Core Files for Stage 5 Line-by-Line Walkthrough

| # | Core File | Lines | Why This File Is Essential |
|---|---|---:|---|
| 1 | `ingestion/settings.py` | 33 | Centralizes `CRYPTO_PAIRS` parsing, WebSocket topology (`WS_MODE`), Kafka durability (`acks`/`retries`), and commit batch sizing. |
| 2 | `ingestion/producer.py` | 204 | Implements live Coinbase WebSocket streaming, thread-safe `SequenceTracker` gap detection, per-pair threading, and `SIGINT`/`SIGTERM` shutdown. |
| 3 | `ingestion/consumer.py` | 105 | Owns Bronze `public.raw_trades` DDL + index creation and resilient Kafka-to-Postgres batch commits. |
| 4 | `airflow/dags/daily_candles_dag.py` | 115 | Orchestrates Coinbase REST candle backfill (`[time, low, high, open, close, volume]`), `execute_values` batching, and triggers dbt downstream. |
| 5 | `airflow/dags/dbt_run_dag.py` | 29 | Chains `dbt run >> dbt test` inside the custom Airflow container when triggered by `daily_candles`. |
| 6 | `airflow/dags/alerting.py` | 35 | Sends sanitized `ALERT_WEBHOOK_URL` failure payloads without exposing secret URLs in Airflow logs. |
| 7 | `dbt/models/staging/stg_trades.sql` | 23 | Solves at-least-once Kafka replay duplicates via `ROW_NUMBER()` window deduplication and sanity filters. |
| 8 | `dbt/models/marts/agg_hourly_ohlc.sql` | 21 | Demonstrates Postgres `array_agg(...)[1]` ordered first/last pricing and dbt `post_hook` index creation. |
| 9 | `dbt/models/marts/reconciliation.sql` | 35 | Implements stream-vs-official cross-source QA classification (`OK`, `DIVERGENT`, `NO_STREAM_DATA`). |
| 10 | `dashboard/config/settings.py` | 110 | Bridges production PostgreSQL, CI SQLite switching, WhiteNoise compression, and HTTPS cookie flags. |
| 11 | `dashboard/lakehouse/currency.py` | 144 | Implements thread-safe cached FX lookup and USD-pivot conversion across arbitrary currency pairs. |
| 12 | `dashboard/lakehouse/repository.py` | 339 | Encapsulates allowlisted table counts (`ALLOWED_COUNT_TABLES`), parameterized SQL, and DB-down graceful fallbacks. |
| 13 | `dashboard/lakehouse/services.py` | 432 | Orchestrates Postgres-stream vs Coinbase-spot fallback, normalized multi-pair series, and Prometheus metric formatting. |
| 14 | `dashboard/lakehouse/views.py` | 459 | Validates query parameters cleanly, orders lead comparison pairs, renders HTML views, and exposes 10 JSON APIs + `/metrics/`. |

*(Template UI and Chart.js code in `base.html`, `overview.html`, `live.html`, `analytics.html`, and `pipeline.html` is mapped systematically in Stage 4 instead of inflating Stage 5 past 15 files.)*

---

## 6. Stage 3 Diagram Plan

| ID | Diagram | Applies? | Planned File(s) & Scope |
|---|---|---|---|
| **a** | System context diagram | Yes | `01-system-context.mmd/.png` — Operator/Viewer browser, GitHub Actions, Coinbase WebSocket & REST APIs, Webhook receiver, Lakehouse system box. |
| **b** | Architecture / component diagram | Yes | `02-architecture-components.mmd/.png` — Producer, Kafka, Consumer, Airflow DAGs, dbt models, Postgres schemas, Django layers (`views` -> `services` -> `repository`/`currency`). |
| **c** | Folder & module map | Yes | `03-folder-module-map.mmd/.png` — Top-level packages (`ingestion/`, `airflow/`, `dbt/`, `dashboard/`, `docs/`, `.github/`). |
| **d** | Sequence diagrams | Yes | `04a-seq-live-stream.mmd/.png`, `04b-seq-analytics-ajax.mmd/.png`, `04c-seq-batch-airflow-dbt.mmd/.png` — Covers live polling/fallback, in-place Chart.js zoom toggle, and daily batch -> dbt chain. |
| **e** | Data flow diagram | Yes | `05-data-flow.mmd/.png` — Raw JSON frames -> Kafka -> Bronze (`public.*`) -> Silver (`stg_*`) -> Gold (`fact_*`/`agg_*`/`reconciliation`) -> JSON/HTML/`/metrics/`. |
| **f** | Database ER diagram | Yes | `06-database-er.mmd/.png` — `raw_trades`, `raw_candles`, `dim_pair`, `fact_trades`, `agg_hourly_ohlc`, `agg_daily_volume`, `reconciliation`. |
| **g** | UI component tree | Yes | `07-ui-component-tree.mmd/.png` — `base.html` header/filters + 4 page templates + Chart.js widgets + JS state owners. |
| **h** | State diagram | Yes | `08-state-transitions.mmd/.png` — `analytics.reconciliation` status (`NO_STREAM_DATA` / `DIVERGENT` / `OK`) and Live Stream source mode (`auto` -> `postgres_stream` vs `coinbase_ticker` fallback). |
| **i** | Deployment / infrastructure diagram | Yes | `09-deployment-infra.mmd/.png` — Docker network containers (`kafka:9092`, `airflow-db`, `airflow:8080`, `dashboard:8000`, `--profile docker-postgres`), host Postgres (`5432`), host workers, `.env` vars. |
| **j** | Build, test & CI/CD pipeline | Yes | `10-ci-cd-pipeline.mmd/.png` — `.github/workflows/ci.yml` (`ruff` -> `unittest` -> `manage.py test lakehouse`), Docker multi-stage `collectstatic` & `airflow/Dockerfile`. |
| **k** | "Our approach vs better alternative" (x3) | Yes | `11a-alt-orm-vs-dbt-sql.mmd/.png`, `11b-alt-kafka-tx-vs-dbt-dedup.mmd/.png`, `11c-alt-postgres-vs-cloud-lakehouse.mmd/.png`. |

- **Not applicable / empty:** No active Great Expectations config exists inside `quality/expectations/.gitkeep`, so no QA-suite architecture diagram is included beyond Stage 9 discussion.

---

## 7. Gaps, Unverified Areas & Project Inputs Needed Before Continuing

1. **Prompt Inputs Left With Placeholders:**
   - `<NAME>` and `<PATH>` were resolved from the active workspace (`Crypto Market Data Lakehouse`, `e:\Projects\Crypto Lakehouse`) and `README.md:1`.
   - **`My role on the project`** & **`Target roles I'm interviewing for`**: Git history (`git log`) attributes all 13 commits to `Vinaya S Rao <vinayassrao@gmail.com>`, and `CORRECTIONS.md:1-141` shows early review notes on a prior Streamlit/SQLAlchemy draft before the Django/PostgreSQL build. **Please confirm how you want your personal ownership framed across each layer and which target role(s) (e.g., Data Engineer, Backend Python/Django, Platform/SRE) you want emphasized.**
2. **Diagram & PDF Tooling Installed Inside `.venv` (Verified):**
   - Initially missing from the environment (`mmdc`, PDF libraries), so `@mermaid-js/mermaid-cli` (`12.2.0` at `.venv\node_modules\.bin\mmdc.cmd`) and Python packages (`markdown`, `fpdf2==2.9.0`, `pypdf==7.2.0`, `Pillow==13.0.0`) were installed inside `.venv/` (gitignored, keeping repo status clean). Confirmed `mmdc` renders Mermaid diagrams to PNG cleanly.
3. **Authenticated Screens Tested Only Up to Login Gates:**
   - Django Admin (`/admin/`, `dashboard/lakehouse/admin.py:1-46`) and Airflow Web UI (`http://127.0.0.1:8080/`) are protected by sign-in screens; DAG structure and execution were verified via `docker exec airflow airflow dags list` and `airflow dags list-runs` rather than interactive login clicks.
4. **Live Webhook Delivery (`ALERT_WEBHOOK_URL`):**
   - `.env` leaves `ALERT_WEBHOOK_URL` unset (`ingestion/tests.py:83-96` verifies `build_failure_payload` via unit mock; live external Slack/Discord HTTP delivery was not triggered).
5. **Empty Placeholder Directory (`quality/expectations/.gitkeep`):**
   - Present in git with `0` bytes and no `.json` expectation files or test runner.
