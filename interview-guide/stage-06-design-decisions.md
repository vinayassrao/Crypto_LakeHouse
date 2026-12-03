# Stage 6: Architecture Decisions & Better Alternatives

> **How to use this chapter:** Interviewers rarely ask only *"what did you build?"* — senior engineers ask ***"why did you build it that way instead of X, and what breaks when you scale 10×?"***. Below is every major engineering decision across **Boxes `1`–`15`** and **Arrows `A`–`T`**, with every rationale explicitly tagged **`[From commits/docs]`** (stated directly in repo documentation, code comments, or git history) or **`[Inferred]`** (deduced from reading the implementation).

---

## Decision Matrix Overview

| # | Decision Area | What We Chose (Code Location) | Main Alternative | Rationale Source |
|---:|---|---|---|---|
| 1 | **Transformation timing** | **ELT:** append raw into Bronze (`public.raw_*`), clean in dbt (`analytics.*`) | ETL (clean before inserting) | `[From commits/docs]` (`README.md:138`) |
| 2 | **Warehouse engine** | **PostgreSQL 16/18** (with SQLite CI test switch in `dashboard/config/settings.py:65-71`) | DuckDB (single-writer) or Cloud OLAP (Snowflake / BigQuery) | `[From commits/docs]` (`README.md:139`, `README.md:155`) |
| 3 | **Streaming durability** | **At-least-once Kafka** (`ingestion/producer.py:58-66`) + dbt `ROW_NUMBER()` dedup (`dbt/models/staging/stg_trades.sql:7-9`) | Flink / Kafka Streams stateful 2-phase commit upserts | `[From commits/docs]` (`README.md:140`, `CORRECTIONS.md:132`) |
| 4 | **Dashboard & DB layer** | **Django 6 + unmanaged ORM + parameterized SQL** (`dashboard/lakehouse/repository.py:19-339`, `dashboard/lakehouse/models.py:14`, `dashboard/lakehouse/models.py:42`) | Streamlit/SQLAlchemy or pure Django migrations + ORM | `[From commits/docs]` + `[Inferred]` (`README.md:141`, `CORRECTIONS.md:38-64`) |
| 5 | **Frontend interactivity** | **SSR HTML + Vanilla JS polling + Chart.js 4.4.4 CDN** (`dashboard/lakehouse/templates/lakehouse/base.html:9`, `dashboard/lakehouse/templates/lakehouse/analytics.html:116-143`) | React / Next.js SPA + Django WebSockets | `[Inferred]` (`commit d589e3c`) |
| 6 | **Live tick latency** | **Direct Bronze read (`Arrow N`) + 120s Coinbase Spot fallback (`Arrow P`)** (`dashboard/lakehouse/services.py:280-395`) | Read only Gold `analytics.*` (`Arrow O`) | `[Inferred]` |
| 7 | **Multi-currency UX** | **USD-pivot math + 300s `threading.Lock` cache** (`dashboard/lakehouse/currency.py:42-45`, `dashboard/lakehouse/currency.py:97-144`) | Store converted columns in SQL or call Coinbase per request | `[Inferred]` |
| 8 | **Container topology** | **Compose profiles (`web`, `docker-postgres`) + host `.venv` workers** (`docker-compose.yml:18-23`, `docker-compose.yml:85-97`) | Full containerized workers + forced Postgres | `[From commits/docs]` (`README.md:85-94`) |
| 9 | **Telemetry & alerts** | **Zero-dep `/metrics/` text gauges + sanitized `ALERT_WEBHOOK_URL`** (`dashboard/lakehouse/views.py:454-459`, `airflow/dags/alerting.py:24-35`) | Bundled Prometheus/Grafana/ELK containers in Compose | `[From commits/docs]` + `[Inferred]` (`README.md:149-156`) |
| 10 | **CI test discipline** | **SQLite override + mocks + Ruff `pyproject.toml`** (`.github/workflows/ci.yml:1-26`, `pyproject.toml:1-3`) | Spin up live Kafka + Postgres services on GitHub runners | `[From commits/docs]` + `[Inferred]` (`commit 4a966ee`, `f087e26`) |

---

## 1. ELT Into Append-Only Bronze vs. Clean-Before-Load ETL

- **What we chose:** Raw Coinbase WebSocket matches (`ingestion/consumer.py:18-37`) and raw daily REST candles (`airflow/dags/daily_candles_dag.py:25-44`) append directly into `public.raw_trades` and `public.raw_candles` (**Box `9`**) without `UNIQUE` keys or pre-cleaning. All deduplication, zero-value filtering, and business rules happen inside dbt Silver/Gold SQL (`dbt/models/staging/stg_trades.sql:1-23`, `dbt/models/staging/stg_candles.sql:1-23`, **Boxes `10`–`11`**).
- **Why:**
  - `[From commits/docs]`: `README.md:138` states raw rows land append-only so any transformation bug can be fixed by updating SQL and re-running dbt without re-fetching source APIs or losing historical ticks. `CORRECTIONS.md:124` confirms candle re-inserts deliberately create duplicates resolved by `stg_candles` (`order by ingested_at desc`).
- **Alternatives & trade-offs:**
  - *ETL (transform in Python before SQL insert):* Cleaner raw tables, but if Coinbase returns an unexpected format or a calculation rule changes (e.g., changing reconciliation tolerance), already-transformed past months cannot be recomputed from raw history.
- **When ETL wins:** Strict PII/compliance redaction where forbidden fields must never touch disk unmasked, or massive noisy IoT logs where filtering 95% junk upstream saves storage/network bandwidth.

---

## 2. PostgreSQL Client-Server Warehouse vs. DuckDB / SQLite / Cloud OLAP

![Decision 3 Local Compose vs Cloud Scale](assets/diagrams/11c-alt-postgres-vs-cloud-lakehouse.png)

> **Simple Explanation (Explain Like I'm 10):** Compare our **left green card** against the **right amber upgrade card**: the **left** lets anyone run the entire lakehouse free on one laptop using Docker Compose, 1-broker KRaft Kafka, and PostgreSQL (avoiding file locks with zero cloud bill). The **right** shows how every layer swaps cleanly later when scaling to billions of rows: Managed Kafka (MSK), `per_pair` sharded workers, Snowflake or BigQuery via dbt adapter swap, and Grafana.

**Detailed Explanation (Step-by-Step):**
1. **Our Approach (`Left Green Card` — Boxes `4, 9, 11, 13`):** Combines single-node KRaft Kafka (`apache/kafka:3.8.0`, zero ZooKeeper), PostgreSQL (`16/18`), Docker Compose (`docker-compose.yml:1-109`), and Django into a reproducible zero-cost local stack. PostgreSQL provides true client-server concurrency so `consumer.py`, Airflow/`dbt`, and Django never hit single-writer file locks like DuckDB or SQLite (`README.md:139`).
2. **Production Upgrade Path (`Right Amber Card` — `README.md:140, 155-156`):** Horizontally scale ingest threads via existing `WS_MODE=per_pair` (`ingestion/settings.py:28-32`), swap single-broker Kafka for Managed MSK / Confluent Cloud (`confluent-kafka`), swap `dbt-postgres` for `dbt-snowflake` or BigQuery at multi-billion-row OLAP scale, and wire Grafana to `/metrics/` + Slack/PagerDuty to `ALERT_WEBHOOK_URL`.
3. **Bottom Trade-Off Takeaway:** Clean modular boundaries keep local onboarding zero-cost while preserving a direct cloud scale migration path.

- **What we chose:** **PostgreSQL 16/18** as the central lakehouse store (`docker-compose.yml:18-34`, `dbt/profiles.yml:5-11`, `dashboard/config/settings.py:73-82`), paired with `DJANGO_DB_ENGINE=sqlite` strictly for fast CI tests (`dashboard/config/settings.py:65-71`).
- **Why:**
  - `[From commits/docs]`: `README.md:139` explicitly explains DuckDB's single-writer file lock would block concurrent writes from `ingestion/consumer.py` (`Box 5`) and `daily_candles_dag.py` (`Box 6`), dbt builds (`Box 8`), and Django reads (`Box 13`). For multi-terabyte OLAP scale, `README.md:139` and `README.md:155` note swapping `dbt-postgres` for `dbt-snowflake` / BigQuery is straightforward.
- **Alternatives & trade-offs:**
  - *SQLite everywhere:* Fails under simultaneous Kafka inserts + Airflow dbt rebuilds (`database is locked` errors).
  - *DuckDB + MotherDuck / Parquet files:* Superior columnar scan compression for multi-billion-row historical analytics, yet lacks native Django Admin / multi-writer OLTP insertion simplicity for real-time ticks.
  - *Snowflake / BigQuery / ClickHouse:* Wins easily once tables cross tens of millions of rows or heavy `GROUP BY` scans, at the cost of cloud accounts/billing instead of a zero-cost local Compose setup.

---

## 3. At-Least-Once Kafka + dbt Dedup vs. Stateful Exactly-Once Streaming

![Decision 2 Kafka Delivery vs dbt Dedup](assets/diagrams/11b-alt-kafka-tx-vs-dbt-dedup.png)

> **Simple Explanation (Explain Like I'm 10):** Look at the **left green path** versus the **right amber path**. **On the left (our build)**, fast truck drivers (`consumer.py`) unload trade batches straight onto the Bronze loading dock without pausing to check if a duplicate arrived, trusting Silver SQL (`ROW_NUMBER`) to clean duplicates later. **On the right (alternative)**, heavy tools like Flink check every trade ID with two-phase commits before saving — needed for instant bank fraud alerts, yet slower and harder to maintain on one laptop.

**Detailed Explanation (Step-by-Step):**
1. **Our Approach (`Left Green Card` — Boxes `3, 4, 5, 10`):** `ingestion/producer.py:58-66` enforces broker durability (`acks=all`, `retries=5`), `ingestion/consumer.py:18-37` executes fast append-only SQL `INSERT` batches (`CONSUMER_BATCH_SIZE`) into unconstrained `public.raw_trades`, and `dbt` Silver (`dbt/models/staging/stg_trades.sql:4-21`) resolves any at-least-once replays deterministically via `ROW_NUMBER() OVER (PARTITION BY trade_id ORDER BY ingested_at ASC) WHERE rn = 1`.
2. **Alternative (`Right Amber Card` — Flink / 2PC Upserts):** Stateful JVM stream engines or row-by-row `ON CONFLICT DO NOTHING` upserts prevent duplicates before disk landing, at the cost of distributed checkpoint state management and reduced insert throughput under burst market ticks.
3. **Bottom Trade-Off Takeaway:** Pairing fast append-only ingest with downstream SQL window deduplication guarantees exact analytics (`CORRECTIONS.md:132`) with minimal operational overhead.

- **What we chose:**
  - Producer (`Box 3`) configures durability (`acks=all`, `retries=5`, `ingestion/settings.py:31-32`) plus thread-safe `SequenceTracker` gap warnings (`ingestion/producer.py:29-46`).
  - Consumer (`Box 5`) performs fast append-only `INSERT` batches (`CONSUMER_BATCH_SIZE`, `ingestion/consumer.py:89-99`) without DB `ON CONFLICT` locks or two-phase distributed transactions.
  - dbt Silver (`Box 10`) guarantees uniqueness via `ROW_NUMBER() OVER (PARTITION BY trade_id ORDER BY ingested_at) ... WHERE rn = 1` (`dbt/models/staging/stg_trades.sql:7-9`, `dbt/models/staging/stg_trades.sql:21`), verified by dbt `unique` + `not_null` gates (`dbt/models/schema.yml:4-9`, `Box 12`).
- **Why:**
  - `[From commits/docs]`: `CORRECTIONS.md:132` highlights that Kafka auto-commit + DB batch writes deliver **at-least-once** semantics safely precisely because `stg_trades` deduplicates on `trade_id` downstream. `README.md:140` adds that local single-broker KRaft Kafka (`apache/kafka:3.8.0`, `docker-compose.yml:2-16`) demonstrates the event-log decoupling pattern without ZooKeeper overhead, while `README.md:155` documents upgrading to managed MSK / Confluent Cloud + `confluent-kafka` in production.
- **Alternatives & trade-offs:**
  - *Apache Flink / Kafka Streams + idempotent Postgres `ON CONFLICT DO NOTHING` upserts:* Eliminates duplicates before hitting disk, raising operational complexity (checkpoint state stores, JVM clusters) and lowering raw write speed on `raw_trades`.
- **When stateful streaming wins:** Sub-second fraud scoring or algorithmic trading execution that reads a downstream table *before* any SQL view/dedup layer executes and cannot tolerate duplicate rows even momentarily.

---

## 4. Django 6 + Unmanaged Models + Raw Parameterized SQL vs. Streamlit/SQLAlchemy or Pure ORM

![Decision 1 ORM vs dbt SQL](assets/diagrams/11a-alt-orm-vs-dbt-sql.png)

> **Simple Explanation (Explain Like I'm 10):** Compare the **left green card (what we chose)** against the **right amber card (alternative)**. On the **left**, **dbt** builds and indexes all analytical database tables (`analytics.*`), while **Django** puts a *'Look, Do Not Touch'* badge (`managed = False`) on them and runs clean raw SQL (`repository.py`). On the **right**, letting Django auto-migrations own analytics tables easily clashes whenever dbt rebuilds views and tables.

**Detailed Explanation (Step-by-Step):**
1. **Our Approach (`Left Green Card` — Boxes `10, 11, 13`):** `dbt` exclusively manages DDL (`CREATE VIEW` / `CREATE TABLE`), `ROW_NUMBER()` deduplication, and `post_hook` index creation (`dbt/models/marts/fact_trades.sql:1-21`). Django declares `DimPair` and `FactTrade` with `managed = False` (`dashboard/lakehouse/models.py:4-50`) for safe Read-Only `/admin/` (`dashboard/lakehouse/admin.py:6-46`), while analytics queries run explicit parameterized SQL (`%s`) inside `dashboard/lakehouse/repository.py:19-339` guarded by `ALLOWED_COUNT_TABLES`.
2. **Alternative (`Right Amber Card` — Pure Django ORM):** Letting `manage.py makemigrations` / `migrate` manage analytics DDL creates migration conflicts when `dbt run` replaces marts, and makes window deduplication, `DISTINCT ON`, and `array_agg` OHLC aggregations harder to express and tune than direct SQL.
3. **Bottom Trade-Off Takeaway:** Isolating schema ownership inside dbt prevents migration collisions while keeping Django's read paths fast and SQL-injection safe.

- **What we chose:**
  - Replaced the earlier Streamlit + SQLAlchemy design (`CORRECTIONS.md:23-64`) with **Django 6** (`requirements.txt`, `README.md:141`).
  - **dbt owns DDL (`analytics.*`)** while Django declares `DimPair` and `FactTrade` with **`managed = False`** (`dashboard/lakehouse/models.py:14`, `dashboard/lakehouse/models.py:42`) wrapped in **`ReadOnlyWarehouseAdmin`** (`dashboard/lakehouse/admin.py:6-20`).
  - All analytics, window functions, `DISTINCT ON`, and batched chart queries live as explicit parameterized SQL inside `dashboard/lakehouse/repository.py:19-339`, guarded by `ALLOWED_COUNT_TABLES` (`:9-16`).
- **Why:**
  - `[From commits/docs]`: `README.md:141` notes Django replaced a lightweight prototyping UI to add a structured web framework, parameterized Postgres queries, testable views (`10` unit/view tests in `dashboard/lakehouse/tests.py`), JSON APIs, and read-only Admin. Commit `bb1ea68` introduced Django; commit `26cb2e9` refactored views into SOLID `repository.py` + `services.py` layers with batching and indexes.
  - `[Inferred]`: Keeping analytical tables `managed = False` prevents Django `manage.py migrate` from colliding with `dbt run` recreating tables in schema `analytics`, while raw SQL in `repository.py` expresses Postgres `ROW_NUMBER()`, `DISTINCT ON (product_id)`, and multi-schema queries far more cleanly and predictably than Django ORM `.annotate()` subqueries.
- **Alternatives & trade-offs:**
  - *FastAPI + React + SQLAlchemy:* Faster async I/O throughput under thousands of concurrent websocket API users, but loses Django's batteries-included `/admin/`, template `json_script`, built-in CSRF/session middleware, and unified monolith deployment.
  - *Streamlit / Superset / Metabase:* Zero custom frontend CSS/JS work, yet inflexible URL routing, awkward `/metrics/` endpoint hosting, and hard-to-test interactive callbacks.

---

## 5. Server-Rendered HTML + Vanilla JS Polling + Chart.js CDN vs. React SPA + WebSockets

- **What we chose:** Multi-page SSR templates (`base.html`, `overview.html`, `live.html`, `analytics.html`, `pipeline.html`) paired with Chart.js `4.4.4` from jsDelivr CDN (`dashboard/lakehouse/templates/lakehouse/base.html:9`), a custom canvas wick plugin (`dashboard/lakehouse/templates/lakehouse/analytics.html:116-143`), `AbortController` polling (`dashboard/lakehouse/templates/lakehouse/overview.html:195-199`, `dashboard/lakehouse/templates/lakehouse/live.html:154-158`), and `history.replaceState()` (`dashboard/lakehouse/templates/lakehouse/analytics.html:221`).
- **Why:**
  - `[From commits/docs]`: Commit `d589e3c` redesigned the dashboard into 4 tabs with AJAX zoom/hourly toggles, custom logo, and Chart.js visualizations.
  - `[Inferred]`: Rendering via Django templates keeps `dashboard/Dockerfile:1-18` pure Python (`python:3.12-slim`) with **zero Node.js / Vite / Webpack build pipeline**! Using `json_script` seeds initial charts instantaneously on page paint without waiting for a second API round-trip, while `AbortController` prevents slow `/api/live/` responses from overwriting newer ticks out of order.
- **Alternatives & trade-offs:**
  - *React/TypeScript SPA + Django Channels (WebSockets):* True push-based millisecond UI updates and zero full-page flicker on top filter changes, at the price of dual JS/Python toolchains, Redis channel layers, and complex state sync.
- **Important nuance:** Because Chart.js `4.4.4` loads from `cdn.jsdelivr.net` (`dashboard/lakehouse/templates/lakehouse/base.html:9`), strict air-gapped networks without internet access would fail to draw canvases unless the `.min.js` bundle is vendored locally into `dashboard/lakehouse/static/`.

---

## 6. Direct Bronze Read (`Arrow N`) + 120s Spot Fallback (`Arrow P`) vs. Gold-Only Reads (`Arrow O`)

- **What we chose:** `dashboard/lakehouse/services.py:366-395` reads the latest 60 ticks directly from **Box `9` (`public.raw_trades`, Arrow `N`)** (`repository.get_raw_trade_points`) instead of waiting for `dbt_transform` (`Box 8`), and automatically falls back to live Coinbase REST `/products/<pair>/ticker` (`dashboard/lakehouse/market_feed.py:16`, **Arrow `P`**) whenever the newest DB trade timestamp is older than `120` seconds (`_is_recent_timestamp(..., max_age_seconds=120)`, `dashboard/lakehouse/services.py:280-291`). Meanwhile, the `Recent Streamed Trades` table (`dashboard/lakehouse/templates/lakehouse/live.html:64-75`) reads Gold **`analytics.fact_trades` (`Box 11`, Arrow `O`)** on full page load.
- **Why:**
  - `[Inferred]`: Waiting for a daily or manual Airflow `dbt run` before showing a live ticker would freeze `Overview` and `Live Stream` behind batch schedules. Reading `raw_trades` for live curves gives sub-second consumer visibility (`BATCH_COMMIT_SIZE=1`), while falling back to Coinbase REST after `120s` ensures reviewers browsing the UI without active `producer.py`/`consumer.py` processes still see real live market prices instead of flat stale charts!
- **Trade-off (highlighted in Stage 4):** During idle periods (>120s without `producer.py` running), Hero live spot price (`$59,671.63` on Overview) can differ slightly from the `Multi-Currency Market Overview` row price (`$59,959.76` closed bar from `analytics.stg_candles`/`agg_hourly_ohlc`), and `Recent Streamed Trades` only reflects trades up to the most recent `dbt run`.

---

## 7. USD-Pivot Currency Conversion + 300s In-Process FX Cache (`Arrow P`)

- **What we chose:** Fetching `https://api.coinbase.com/v2/exchange-rates?currency=USD` once every `300` seconds behind `threading.Lock()` (keeping the actual HTTPS call *outside* the lock, `dashboard/lakehouse/currency.py:115-144`), falling back transparently to native currency symbols via `resolve_effective_currency` (`:82-94`), and converting cross-currencies (`EUR -> USD -> INR`) via USD pivot math `(amount / from_rate) * to_rate` (`:97-112`).
- **Why:**
  - `[Inferred]`: Tracks both native USD/EUR/GBP quotes (`BTC-EUR`, `BTC-GBP`, `BTC-USD`) and viewer preferences (`INR`, `JPY`) cleanly without bloating `raw_trades` with 6 pre-computed FX columns or hitting Coinbase's rate limits on every browser refresh. Running HTTP outside `_FX_LOCK` prevents thread starvation under load.
- **Alternatives & trade-offs:**
  - *Per-process memory vs Redis FX cache:* With `gunicorn --workers 3` (`dashboard/Dockerfile:18`), each worker keeps its own 300s `_FX_CACHE` (up to 3 redundant upstream fetches every 5 minutes — trivial here, whereas a 50-worker microservice fleet should share Redis). Also uses *spot* FX rates cleanly for display across historical 350-day charts rather than historical daily FX rates (`[Inferred]`, noted as an honest simplification in Stage 9).

---

## 8. Docker Compose Profiles (`web`, `docker-postgres`) + Host `.venv` Ingestion

- **What we chose:** Always-on core containers `kafka` (`:9092`), `airflow-db`, and `airflow` (`:8080`), while gating `warehouse` behind `profiles: ["docker-postgres"]` (`docker-compose.yml:18-21`) and `dashboard` behind `profiles: ["web"]` (`:85-91`), using `host.docker.internal:5432` to let containers talk to host PostgreSQL (`:68,97`). Meanwhile `producer.py` and `consumer.py` run directly on the host Python `.venv` (`README.md:91-95`).
- **Why:**
  - `[From commits/docs]`: `README.md:85-89` shows two commands explicitly avoiding port `5432` clashes on machines that already run PostgreSQL locally (`postgresql-x64-18` on this workstation).
  - `[Inferred]`: Keeping `producer.py` and `consumer.py` in host `.venv` makes iterating, viewing terminal match logs cleanly, and hitting `Ctrl+C` effortless without rebuilding Docker images, while keeping Compose ready to host the web dashboard (`--profile web`) when demonstrating production Gunicorn + WhiteNoise serving.
- **Alternative:** Containerizing `producer` and `consumer` with `restart: unless-stopped` + `depends_on: kafka` — strongly recommended for always-on cloud/VM deployments so terminal closures don't stop ingestion.

---

## 9. Dependency-Free Prometheus `/metrics/` & Secret-Safe Webhook Alerting (`Box 15`)

- **What we chose:** Hand-rolled Prometheus `0.0.4` text metrics endpoint at `GET /metrics/` (`dashboard/lakehouse/views.py:454-459`, `dashboard/lakehouse/services.py:398-432`) and optional `ALERT_WEBHOOK_URL` failure callbacks logging only `type(exc).__name__` (`airflow/dags/alerting.py:24-35`).
- **Why:**
  - `[From commits/docs]`: Commit `d670f9a` and `README.md:149`, `README.md:151`, `README.md:156` establish `/metrics/` and `ALERT_WEBHOOK_URL` as production-readiness foundations that external Prometheus + Grafana and Slack/PagerDuty plug into without shipping heavy monitoring containers inside default `docker-compose.yml`. `airflow/dags/alerting.py:34` explicitly documents hiding full URLs/tokens from Airflow exception logs.
  - `[Inferred]`: Formatting the 6 gauges cleanly with Python strings (`# HELP`, `# TYPE`, `gauge`) avoids maintaining separate multiprocess Prometheus registry temp dirs across Gunicorn's 3 workers (`--workers 3`).
- **Alternative:** `django-prometheus` + bundled `prom/prometheus` & `grafana/grafana` containers in Compose — adds HTTP request latency histograms (`p95`/`p99`) automatically at the cost of ~500MB extra RAM locally.

---

## 10. Fast SQLite/Mocked CI + Explicit Ruff Module Config (`pyproject.toml`)

- **What we chose:** `.github/workflows/ci.yml:10-26` runs on `ubuntu-latest` with Python 3.12: `ruff check ingestion airflow dashboard` -> 6 unit tests in `ingestion/tests.py` -> 10 SQLite-backed Django tests (`DJANGO_DB_ENGINE=sqlite`). `pyproject.toml:1-3` teaches `ruff` isort that `airflow` is third-party and `alerting` is first-party.
- **Why:**
  - `[From commits/docs]`: Commit `f087e26` fixed Ruff `EXE001` executable permissions on `dashboard/manage.py`; commit `4a966ee` fixed Ruff `isort` CI failures via `pyproject.toml` and scoped Django tests so CI checks pass cleanly in seconds without booting Docker/Kafka/Postgres on GitHub Actions runners (`[Inferred]`).
- **Trade-off:** Fast mocked CI feedback catches regressions in API views, currency math, query clamping, sequence gaps, and webhook payload generation automatically, **but** does not exercise real PostgreSQL window SQL (`array_agg`, `DISTINCT ON`, `ROW_NUMBER`), live WebSockets, or `dbt test` inside GitHub Actions (verified instead against live Postgres).

---

## `[Inferred]` Rationales Collected Here (For Stage 10 Verification)

To respect **Hard Rule 2**, these inferred motivations will be surfaced in **Stage 10 ("Questions for the author")** for your confirmation:
1. Repeating `DEFAULT_PAIRS` in both `ingestion/settings.py:8-12` and `dashboard/lakehouse/currency.py:10-14` for independent container packaging.
2. Intentionally running `requests.get()` outside `_FX_LOCK` (`dashboard/lakehouse/currency.py:126-140`) to prevent Gunicorn worker blocking.
3. Setting `BATCH_COMMIT_SIZE` default `1` (`ingestion/settings.py:33`) for immediate Live Stream UI visibility rather than throughput optimization.
4. Adding direct Bronze `public.raw_trades` reads + `120s` Coinbase Spot fallback (`dashboard/lakehouse/services.py:366-395`) so the UI never looks frozen when batch dbt or streaming workers are idle.
5. Using `0.5` (50%) divergence threshold in `dbt/models/marts/reconciliation.sql:29` to accommodate partial intraday local streaming runs.
6. Using Vanilla JS + Chart.js `4.4.4` CDN + custom `wickPlugin` (`dashboard/lakehouse/templates/lakehouse/analytics.html:116-143`) instead of Node/React to keep `dashboard/Dockerfile` Python-only.
7. Exposing JSON endpoints (`/api/pairs/`, `/api/currencies/`, `/api/overview/`, `/api/reconciliation/`, `/api/daily-volume/`) proactively beyond what current tab JavaScript calls (`stage-04-ui-to-code-map.md`).

---

## New Terms Introduced in Stage 6

| Term | Plain-English Definition | Analogous Picture | Where Used in This Repo |
|---|---|---|---|
| **Single-Writer Lock** | File-based database constraint (e.g., SQLite, DuckDB) allowing only one process to write at a time while blocking concurrent writers. | A single physical notebook passed around one person at a time vs a shared client-server ledger. | Contrast rationale in `README.md:139` |
| **At-Least-Once Delivery** | Guarantee that a message won't be lost on crashes, though rare duplicates can arrive if offset commits lag writes. | Dropping a duplicate envelope in the mailbox and having the receiver discard copies with matching IDs. | `ingestion/consumer.py:89-99` + `dbt/models/staging/stg_trades.sql:7-9` (`CORRECTIONS.md:132`) |
| **Thread Contention** | Threads queuing idle behind a shared lock while another thread performs slow network I/O inside the lock. | Everyone waiting in one checkout lane while the cashier makes a 3-minute phone call. | Avoided in `dashboard/lakehouse/currency.py:118-140` |
| **KRaft Mode** | Modern Apache Kafka mode (`3.x`) using internal Raft consensus instead of requiring an external ZooKeeper cluster. | A built-in management team inside Kafka instead of hiring a separate ZooKeeper coordinator service. | `docker-compose.yml:8-16`, `README.md:18` |
| **Architectural Trade-off** | Consciously accepting a known drawback (e.g., no live DB in CI tests, spot FX for historical charts) in exchange for a bigger win (fast CI, zero cloud cost). | Picking a nimble hatchback for city errands while designing clear hitch points to tow cargo later. | Across `README.md:136-156` |

---

**STOPPED AT STAGE 6:** Reply **`next`** to proceed to **Stage 7: Tools & Technologies Deep Dive** (Kafka, PostgreSQL, dbt, Airflow, Django, Gunicorn/WhiteNoise, Chart.js, Docker Compose, and Ruff).
