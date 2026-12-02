# Stage 7: Tools & Technologies Deep Dive

> **How to use this chapter:** Interviewers frequently zoom into a single box on your diagram and ask tool-specific questions (*"How does Kafka track offsets?", "How does dbt know build order?", "What does Gunicorn do that `runserver` doesn't?"*). Every section below pairs plain-English fundamentals with exact `file:line` wiring inside **Crypto Market Data Lakehouse** and real CLI commands verified in `README.md`, `docs/USER_GUIDE.md`, and `.github/workflows/ci.yml`.

---

## Tooling Stack Map (Linked to Stage 1.5 Boxes `1`–`15`)

| # | Tool / Technology | Version / Pin (`requirements.txt` / Compose) | Stage 1.5 Box / Arrow | Primary Role in This Repo |
|---:|---|---|---|---|
| 1 | **Apache Kafka & `kafka-python`** | `apache/kafka:3.8.0` / `kafka-python>=2.2.0` | Box `4` (Arrows `B`, `C`) | Durable append-only event log decoupling WebSocket capture from Postgres writes |
| 2 | **PostgreSQL & `psycopg2-binary`** | `postgres:16` (Docker) / `postgresql-x64-18` (host) / `psycopg2-binary>=2.9,<3` | Boxes `7`, `9`, `10`, `11` | Concurrent multi-writer lakehouse DB (`public.*`, `analytics.*`) + Airflow metadata store |
| 3 | **dbt Core & `dbt-postgres`** | `dbt-postgres>=1.8` | Boxes `10`–`12` (Arrows `J`–`M`) | SQL DAG transformations (`stg_*` views -> `analytics.*` tables), `post_hook` indexes, `13` schema gates |
| 4 | **Apache Airflow** | `apache/airflow:2.9.0` + `LocalExecutor` | Boxes `6`, `8` (Arrows `E`–`J`, `R`, `S`) | Scheduled `@daily` Coinbase candle ingest + event-driven `dbt_transform` trigger + webhook alerts |
| 5 | **Django & WhiteNoise** | `django>=5.1,<6.1` / `whitenoise>=6.7,<7` | Box `13` (Arrows `N`–`Q`, `T`) | Web views, JSON APIs, `/metrics/`, read-only `/admin/`, SQLite CI toggle, compressed static serving |
| 6 | **Gunicorn & WSGI** | `gunicorn>=22,<24` | Box `13` (`dashboard/Dockerfile:18`) | Multi-worker production HTTP server running Django WSGI (`dashboard/config/wsgi.py:1-6`) |
| 7 | **Chart.js & Browser JS** | `chart.js@4.4.4` CDN + Vanilla ES6 | Box `14` (Arrow `Q`) | Interactive line, sparkline, bar, and custom-wick candlestick charts + `AbortController` polling |
| 8 | **Docker & Compose Profiles** | `docker-compose.yml` v2 syntax | Infra hosting Boxes `4`, `6`–`8`, opt `9`, `13` | Isolated bridge networking, healthchecks, named volumes, `--profile` conflict avoidance |
| 9 | **Ruff & GitHub Actions CI** | `ruff>=0.6`, `pyproject.toml:1-3` | CI Pipeline (`.github/workflows/ci.yml:1-26`) | Automated linting (`isort`), unit tests (`ingestion`), and SQLite Django tests on `main` |
| 10 | **Python Ecosystem (`dotenv`, `websocket-client`, `requests`)** | Python `3.12`, `python-dotenv>=1.0,<2`, `websocket-client>=1.7,<2`, `requests>=2.31,<3` | Host `.venv` (`Boxes 3`, `5`) + APIs (`Arrows A`, `E`, `P`) | Virtualenv isolation, `.env` parsing, persistent WebSocket streams, pooled HTTPS sessions |

---

## 1. Apache Kafka (`apache/kafka:3.8.0`) & `kafka-python`

- **What it is:** A distributed, partitioned append-only commit log for streaming events cleanly between independent producers and consumers.
- **One-line analogy:** A multi-track DVR recording every market tick in order so consumer apps can read live, pause, or rewind by offset without dropping frames.
- **How we use it (`Box 4`, Arrows `B` & `C`):**
  - Runs in **KRaft mode** (self-managed metadata quorum on `CONTROLLER://:9093`, zero ZooKeeper container needed) inside `docker-compose.yml:2-16`, exposing `PLAINTEXT://localhost:9092`.
  - Producer (`ingestion/producer.py:58-66`) writes JSON match events into topic `trades.raw` (`ingestion/settings.py:29`) with `acks=all` and `retries=5`.
  - Consumer (`ingestion/consumer.py:60-68`) joins consumer group `group_id="trade-loader"` with `auto_offset_reset="earliest"`.
- **Commands & flags to know:**
  - Start broker: `docker compose up -d kafka` (`docker-compose.yml:2`)
  - Check broker logs: `docker compose logs -f kafka`
  - Producer mode switch in `.env`: `WS_MODE=single` vs `WS_MODE=per_pair` (`ingestion/settings.py:28`)
- **Alternatives & when to switch:**
  - *Redis Streams:* Simpler memory-backed queue for tiny setups, lacks disk-first multi-day retention semantics.
  - *AWS MSK / Confluent Cloud + `confluent-kafka` (C librdkafka):* Documented in `README.md:140` and `README.md:155` for multi-broker replication, SASL auth, and higher C-level throughput.
- **Interview Q&A:**
  - *Q: What does `KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092` (`docker-compose.yml:11`) do?*
    **A:** Kafka brokers return their advertised address inside initial metadata handshakes. Because our Python producer and consumer run on the host OS (outside Docker network), `localhost:9092` tells `kafka-python` cleanly how to reach the mapped broker port `9092:9092` (`docker-compose.yml:5-6`).
  - *Q: Why did `requirements.txt:1` pin `kafka-python>=2.2.0` (`CORRECTIONS.md:18`, `CORRECTIONS.md:70`)?*
    **A:** Pre-`2.2` releases lacked protocol compatibility with modern `3.8+` / `4.0` Kafka brokers, and the unmaintained `kafka-python-ng` fork was archived (`CORRECTIONS.md:72`).

---

## 2. PostgreSQL (`16` / `18`) & `psycopg2-binary`

- **What it is:** An open-source, ACID-compliant, client-server relational database supporting window functions, array aggregates, custom indexes, and multiple concurrent readers/writers.
- **One-line analogy:** A bank vault ledger where cashiers (`consumer.py`), nightly auditors (`Airflow/dbt`), and tellers (`Django`) read and write simultaneously without stepping on each other.
- **How we use it (`Boxes 7`, `9`, `10`, `11`):**
  - Separate databases/instances: `airflow-db` stores Airflow DAG state (`docker-compose.yml:36-49`), while `warehouse` (`PG_DB`, `.env.example:3`) holds Bronze tables in `public` (`raw_trades`, `raw_candles`) and Silver/Gold models in `analytics` (`dbt/profiles.yml:10-11`).
  - Uses composite descending B-tree indexes (`(product_id, event_time DESC)` on `raw_trades` at `ingestion/consumer.py:29-30` and `fact_trades` at `dbt/models/marts/fact_trades.sql:4`; `(product_id, candle_time DESC)` on `raw_candles` at `airflow/dags/daily_candles_dag.py:36-37`; `(product_id, hour DESC)` on `agg_hourly_ohlc` at `dbt/models/marts/agg_hourly_ohlc.sql:4`) plus PostgreSQL extensions `DISTINCT ON` (`dashboard/lakehouse/repository.py:293`) and 1-indexed `array_agg(...)[1]` (`dbt/models/marts/agg_hourly_ohlc.sql:14`, `dbt/models/marts/agg_hourly_ohlc.sql:17`).
- **Commands & flags to know:**
  - Verify PG readiness in Compose: `pg_isready -U lake -d warehouse` (`docker-compose.yml:31`)
  - Python bulk load helper: `psycopg2.extras.execute_values(...)` (`airflow/dags/daily_candles_dag.py:81-86`)
- **Alternatives & when to switch:**
  - *DuckDB / SQLite:* Great single-process analytics or local CI (`DJANGO_DB_ENGINE=sqlite` in `.github/workflows/ci.yml:25`), fails multi-writer warehouse concurrency (`README.md:139`).
  - *TimescaleDB / ClickHouse / Snowflake:* Switch when tick volume reaches hundreds of millions of rows requiring time-partitioned compression chunks or distributed columnar scans (`README.md:139`, `README.md:155`).
- **Interview Q&A:**
  - *Q: Why create composite indexes on `(product_id, event_time DESC)` instead of indexing `product_id` alone?*
    **A:** Queries like `WHERE product_id = %s ORDER BY event_time DESC LIMIT 60` (`dashboard/lakehouse/repository.py:266-272`) seek directly to the pair in the B-tree and read the newest 60 entries in index order without sorting the whole table.

---

## 3. dbt Core & `dbt-postgres`

- **What it is:** A SQL-first transformation framework ("analytics engineering") that turns `.sql` `SELECT` statements into database views/tables in topological dependency order and runs declarative quality assertions.
- **One-line analogy:** A blueprint compiler for SQL: you write clean `SELECT` queries connected via `{{ ref() }}`, and dbt handles `CREATE VIEW`/`CREATE TABLE` order, hooks, and tests.
- **How we use it (`Boxes 10`–`12`, Arrows `J`–`M`):**
  - Project settings (`dbt/dbt_project.yml:9-14`): `+materialized: view` under `staging/`, `+materialized: table` under `marts/`.
  - Connection profile (`dbt/profiles.yml:1-12`): reads env vars (`PG_HOST`, `PG_USER`, `PG_DB`, `PG_PORT`) dynamically via Jinja `env_var(...)` into schema `analytics` (`threads: 4`).
  - Source lineage & freshness SLAs (`dbt/models/staging/sources.yml:3-15`): tracks `loaded_at_field: ingested_at` with `warn_after` (`24h` trades, `48h` candles) and `error_after` (`168h`).
  - `13` schema quality gates (`dbt/models/schema.yml:1-46`): enforces `unique`, `not_null`, and `accepted_values` (`["USD", "EUR", "GBP", "USDC", "USDT", "BTC", "ETH"]`).
- **Commands you must know (`README.md:100-104`, `docs/USER_GUIDE.md:114-118`, `airflow/dags/dbt_run_dag.py:23`, `airflow/dags/dbt_run_dag.py:27`):**
  ```bash
  cd dbt
  dbt run --profiles-dir .
  dbt test --profiles-dir .
  dbt source freshness --profiles-dir .
  ```
- **Alternatives & when to switch:**
  - *SQLMesh / raw Alembic SQL scripts / Spark SQL:* Handwritten SQL scripts quickly turn into fragile ordered bash files when models depend on each other; dbt builds the DAG automatically from `ref()`.
- **Interview Q&A:**
  - *Q: Why pass `--profiles-dir .` to every dbt command here?*
    **A:** By default dbt looks in `~/.dbt/profiles.yml`. Placing `profiles.yml` right inside `dbt/` with `--profiles-dir .` makes local `.venv` runs (`docs/USER_GUIDE.md:115`) and Airflow container runs (`airflow/dags/dbt_run_dag.py:23`) identical with zero manual file copying into home directories `[Inferred]`.

---

## 4. Apache Airflow `2.9.0`

- **What it is:** A workflow orchestrator representing pipelines as Python DAGs (Directed Acyclic Graphs) with scheduling, retries, logging UI, and failure hooks.
- **One-line analogy:** An automated air-traffic control tower launching batch fetch jobs on schedule and green-lighting dbt runs only after raw landings succeed.
- **How we use it (`Boxes 6`–`8`, Arrows `E`–`J`, `R`–`S`):**
  - Custom Docker image extends `apache/airflow:2.9.0` with `pip install "dbt-postgres>=1.8,<2"` (`airflow/Dockerfile:1-3`) so dbt runs directly inside Airflow (`BashOperator`).
  - Configured with `AIRFLOW__CORE__EXECUTOR: LocalExecutor` backed by container `airflow-db` (`postgres:16`, `docker-compose.yml:36-67`).
  - Bind-mounts `./airflow/dags:/opt/airflow/dags` and `./dbt:/opt/airflow/dbt` (`docker-compose.yml:75-77`) so DAG/SQL edits reflect live without full image rebuilds `[Inferred]`.
  - Two DAGs: `daily_candles` (`@daily`, retries `2`, calls `notify_failure`, triggers `dbt_transform` via `TriggerDagRunOperator` at `airflow/dags/daily_candles_dag.py:94-115`) and `dbt_transform` (`schedule=None`, `dbt run >> dbt test` at `airflow/dags/dbt_run_dag.py:8-29`).
- **Commands to know (`docker-compose.yml:78-83`, Stage 0 recon):**
  - Inspect DAGs: `docker compose exec airflow airflow dags list`
  - Trigger DAG manually from CLI: `docker compose exec airflow airflow dags trigger daily_candles`
  - Web UI: `http://localhost:8080` (`airflow` / `airflow`, `README.md:97`)
- **Alternatives & when to switch:**
  - *Dagster / Prefect / cron:* Airflow `LocalExecutor` suits single-host multi-step DAGs; Dagster wins for asset-first lineage if the orchestrator also owns Python streaming partitions, while `CeleryExecutor`/`KubernetesExecutor` replace `LocalExecutor` across multi-node clusters.
- **Interview Q&A:**
  - *Q: Why avoid Airflow `SequentialExecutor` + SQLite in Docker (`docker-compose.yml:65-66`)?*
    **A:** `SequentialExecutor` only executes one task at a time; using `postgres:16` (`airflow-db`) enables `LocalExecutor` parallel task scheduling and clean state isolation away from warehouse data (`Boxes 7` vs `9`).

---

## 5. Django `6`, Parameterized SQL & WhiteNoise

- **What it is:** A batteries-included Python web framework providing URL routing, views, templates, CSRF protection, ORM models, `/admin/` scaffolding, and test harnesses.
- **One-line analogy:** A pre-wired restaurant kitchen + front counter: routing orders to handlers, rendering HTML menus or JSON plates cleanly, and locking the back office (`/admin/`).
- **How we use it (`Box 13`, Arrows `N`–`Q`, `T`):**
  - Clean separation: `dashboard/config/urls.py` & `dashboard/lakehouse/urls.py` -> defensive input parsing in `views.py` -> FX/live fallback logic in `services.py` & `currency.py` -> allowlisted parameterized SQL in `repository.py`.
  - **Unmanaged Admin models:** `DimPair` & `FactTrade` use `managed = False` (`dashboard/lakehouse/models.py:14`, `dashboard/lakehouse/models.py:42`) behind `ReadOnlyWarehouseAdmin` (`dashboard/lakehouse/admin.py:6-20`) so Django never mutates dbt-managed schemas.
  - **WhiteNoise:** `whitenoise.middleware.WhiteNoiseMiddleware` (`dashboard/config/settings.py:36`) + `CompressedStaticFilesStorage` (`:100`) serves static assets (`logo.jpg`, Django Admin CSS/JS) directly from Python with zero Nginx sidecar.
- **Commands to know (`README.md:108`, `.github/workflows/ci.yml:24-26`, `dashboard/Dockerfile:14`, `dashboard/Dockerfile:18`):**
  ```bash
  python dashboard/manage.py migrate
  python dashboard/manage.py runserver
  python dashboard/manage.py collectstatic --noinput
  DJANGO_DB_ENGINE=sqlite python dashboard/manage.py test lakehouse
  ```
- **Alternatives & when to switch:**
  - *FastAPI:* Higher async JSON throughput if serving pure APIs with zero HTML/Admin UI; lacks built-in admin, templates, and `json_script`.
- **Interview Q&A:**
  - *Q: What happens if you omit `python manage.py collectstatic --noinput` (`dashboard/Dockerfile:14`) when running Gunicorn (`DEBUG=false`)?*
    **A:** In production (`DEBUG=false`), Django stops searching app `static/` directories dynamically; WhiteNoise serves exclusively from `STATIC_ROOT` (`staticfiles/`), so CSS on `/admin/` and `logo.jpg` would return `404` without `collectstatic`.

---

## 6. Gunicorn & WSGI

- **What it is:** **Gunicorn** ("Green Unicorn") is a battle-tested multi-worker **WSGI** (Web Server Gateway Interface) HTTP server for running Python web apps safely in production.
- **One-line analogy:** Django's `runserver` is a single chef cooking one order at a time; Gunicorn hires 3 parallel chefs behind one host stand so slow Postgres/Coinbase requests never freeze everyone else.
- **How we use it (`Box 13`, `dashboard/Dockerfile:18`):**
  - `dashboard/config/wsgi.py:1-6` exposes `application = get_wsgi_application()`.
  - `dashboard/Dockerfile:18` launches:
    `python manage.py migrate --noinput && gunicorn config.wsgi:application --bind 0.0.0.0:8000 --workers 3 --timeout 60`
  - Notice `docker-compose.yml:104` sets `DJANGO_DEBUG=false` for the containerized `web` profile (triggering TLS cookie flags cleanly if deployed behind an HTTPS proxy, `dashboard/config/settings.py:103-108`).
- **Alternatives & when to switch:**
  - *Uvicorn / Daphne (ASGI):* Required if upgrading from 2s JS polling to persistent server-push Django Channels WebSockets (`config/asgi.py` already exists as Django's scaffold, `dashboard/config/settings.py:63`).
- **Interview Q&A:**
  - *Q: Since Gunicorn runs 3 separate OS worker processes (`--workers 3`), what happens to `_FX_CACHE` in `dashboard/lakehouse/currency.py:42-45`?*
    **A:** Each process owns independent memory and maintains its own 300s FX cache (safe via `threading.Lock` within any threads per worker, and low external call rate of <=3 calls per 5 minutes). Under high scale or large worker counts, moving `_FX_CACHE` to Redis avoids per-process duplication `[Inferred]`.

---

## 7. Chart.js `4.4.4` & Vanilla Browser JS

- **What it is:** Lightweight HTML5 `<canvas>` charting library driven cleanly by standard browser JavaScript (`fetch`, `AbortController`, `URLSearchParams`, `history.replaceState`).
- **One-line analogy:** A fast sketching engine inside the browser: Django hands it an initial envelope of JSON (`json_script`), and tiny JS listeners redraw individual panels in place without refreshing the tab.
- **How we use it (`Box 14`, Arrow `Q`):**
  - Loaded once globally via `<script src="https://cdn.jsdelivr.net/npm/chart.js@4.4.4/dist/chart.umd.min.js">` (`dashboard/lakehouse/templates/lakehouse/base.html:9`).
  - Powers 4 chart patterns across templates: multi-pair `%` curves (`ovHeroChart`, `perfChart`), filled 14d mini sparklines (`canvas.sparkline`), rolling real-time ticks (`liveStreamChart` with `animation: false` & 60-point cap, `dashboard/lakehouse/templates/lakehouse/live.html:136`, `dashboard/lakehouse/templates/lakehouse/live.html:181-184`), and custom-wick candlesticks (`wickPlugin` `afterDatasetsDraw` over floating `[open, close]` bars, `dashboard/lakehouse/templates/lakehouse/analytics.html:116-189`).
  - Prevents stale race conditions using `AbortController` (`dashboard/lakehouse/templates/lakehouse/overview.html:195-199`, `dashboard/lakehouse/templates/lakehouse/live.html:154-158`).
- **Alternatives & when to switch:**
  - *TradingView Lightweight Charts / Plotly / React + Recharts:* Dedicated financial libraries give built-in crosshair pan/zoom natively out of the box if traders need multi-indicator technical overlays (RSI/MACD).

---

## 8. Docker & Docker Compose (`--profile`)

- **What it is:** Containerization and declarative multi-service orchestration (`docker-compose.yml`) defining images, ports, healthchecks, named volumes, and optional profiles.
- **One-line analogy:** Standardized shipping containers with color-coded switches (`--profile`) so optional pieces like local database containers turn on only when needed.
- **How we use it (`docker-compose.yml:1-109`):**
  - **Always active on `up -d`:** `kafka` (`9092`), `airflow-db` (`postgres:16` with `pg_isready` healthcheck), `airflow` (`depends_on: airflow-db: service_healthy`, `extra_hosts: host.docker.internal:host-gateway`, `:8080`).
  - **Profile `docker-postgres`:** `warehouse` (`:5432`) for fresh machines without local PostgreSQL (`README.md:86`).
  - **Profile `web`:** `dashboard` (`:8000`) built from `dashboard/Dockerfile` (`README.md:88`).
  - Named persistent volumes (`warehouse_data`, `airflow_db_data`, `docker-compose.yml:107-109`) ensure container restarts do not erase DAG metadata or containerized warehouse tables.
- **Essential Compose commands (`README.md:85-89`, `docs/USER_GUIDE.md:71-85`):**
  ```bash
  docker compose --profile docker-postgres --profile web up -d
  docker compose --profile web up -d
  docker compose --profile web ps
  docker compose --profile web down
  ```

---

## 9. Ruff Linter & GitHub Actions CI

- **What it is:** **Ruff** is an ultra-fast Rust-based Python linter & import sorter; **GitHub Actions** automatically runs Ruff plus unit/view tests on every push or pull request to `main`.
- **One-line analogy:** An automated building inspector checking code formatting, unused imports, executable bits, and unit tests before any commit gets a green checkmark.
- **How we use it (`.github/workflows/ci.yml:1-26`, `pyproject.toml:1-3`):**
  - CI installs `requirements.txt`, executes `ruff check ingestion airflow dashboard`, runs `python -m unittest discover -s ingestion -p "tests.py"` (`6` tests), and runs `DJANGO_DB_ENGINE=sqlite python dashboard/manage.py test lakehouse` (`10` tests).
  - `pyproject.toml:1-3` sets `[tool.ruff.lint.isort]` `known-third-party = ["airflow"]` and `known-first-party = ["alerting"]` so Ruff validates import order consistently inside `airflow/dags/` without needing Airflow installed in the virtual environment (commit `4a966ee`!).
- **Local pre-push command matching CI:**
  ```bash
  ruff check ingestion airflow dashboard
  python -m unittest discover -s ingestion -p "tests.py"
  DJANGO_DB_ENGINE=sqlite python dashboard/manage.py test lakehouse
  ```

---

## 10. Python `3.12`, `.venv`, `python-dotenv`, `websocket-client` & `requests`

- **Why Python `.venv` isolation (`docs/USER_GUIDE.md:23-51`):** Keeps `requirements.txt:1-10` isolated from system packages (`requirements.txt` pins every dependency range intentionally after `CORRECTIONS.md:11-34` warned unpinned installs risk silent major-version breakage).
- **How `.env` loads cleanly from any working directory:** Both `ingestion/settings.py:6`, `ingestion/db.py:7`, and `dashboard/config/settings.py:9` compute `Path(__file__).resolve()... / ".env"` via `load_dotenv(...)` so launching scripts from inside subfolders still finds the repo root `.env` (`[Inferred]`).
- **`websocket-client` vs `requests.Session()`:** Long-lived stateful TCP WebSocket connection (`WebSocketApp.run_forever(ping_interval=20, ping_timeout=10)` at `ingestion/producer.py:150`) captures streaming match frames (`Arrow A`), whereas pooled `requests.Session()` objects reuse TCP/TLS connections cleanly for periodic REST calls (`airflow/dags/daily_candles_dag.py:74`, `dashboard/lakehouse/market_feed.py:8`, `dashboard/lakehouse/currency.py:45`).

---

## Zero-to-Run vs. CI Command Cheat Sheet

| Purpose | Exact Command | Defined / Documented In |
|---|---|---|
| **Start infra + DB + web (fresh machine)** | `docker compose --profile docker-postgres --profile web up -d` | `README.md:86`, `docs/USER_GUIDE.md:71` |
| **Start infra + web (host Postgres active)** | `docker compose --profile web up -d` | `README.md:88`, `docs/USER_GUIDE.md:77` |
| **Run streaming producer / consumer** | `python ingestion/producer.py` & `python ingestion/consumer.py` | `README.md:93-94`, `docs/USER_GUIDE.md:93`, `docs/USER_GUIDE.md:99` |
| **Run dbt models & tests manually** | `cd dbt && dbt run --profiles-dir . && dbt test --profiles-dir .` | `README.md:101-103`, `docs/USER_GUIDE.md:114-116` |
| **Run local Django dev server** | `python dashboard/manage.py migrate && python dashboard/manage.py runserver` | `README.md:108` |
| **Reproduce full GitHub Actions CI locally** | `ruff check ingestion airflow dashboard && python -m unittest discover -s ingestion -p "tests.py" && DJANGO_DB_ENGINE=sqlite python dashboard/manage.py test lakehouse` | `.github/workflows/ci.yml:20-26` |

---

## New Terms Introduced in Stage 7

| Term | Plain-English Definition | Analogous Picture | Where Used in This Repo |
|---|---|---|---|
| **WSGI (Web Server Gateway Interface)** | Standard Python specification defining how a production web server (Gunicorn) calls a Python framework (Django). | A universal electrical plug letting any production web server power any Python web app. | `dashboard/config/wsgi.py:1-6`, `dashboard/Dockerfile:18` |
| **Compose Profile (`profiles:`)** | Docker Compose tag gating optional services so they only start when `--profile <name>` is passed explicitly. | Optional attachment kits that stay boxed until you pass their flag at startup. | `docker-compose.yml:21`, `docker-compose.yml:91` |
| **`host.docker.internal`** | Special Docker DNS hostname resolving from inside a Linux container back to services listening on the host OS. | An intercom extension letting a worker inside a container dial the host machine's Postgres `:5432`. | `docker-compose.yml:61`, `docker-compose.yml:68`, `docker-compose.yml:93`, `docker-compose.yml:97` |
| **`LocalExecutor` (Airflow)** | Airflow execution mode running task instances concurrently as local subprocesses backed by a multi-writer database (`airflow-db`). | A manager delegating several tasks at once inside one server instead of running strictly one at a time. | `docker-compose.yml:65-66` |
| **Composite B-Tree Index** | Multi-column sorted database lookup tree (`(col1, col2 DESC)`) speeding up filtered range/top-N queries. | A phonebook sorted first by city (`product_id`) and immediately in reverse date order (`event_time DESC`). | `ingestion/consumer.py:29-30`, `dbt/models/marts/fact_trades.sql:4`, `dbt/models/marts/agg_hourly_ohlc.sql:4` |
| **`Connection Pooling` (`requests.Session`)** | Reusing established TCP + TLS sockets across repeated HTTP requests instead of re-handshaking every call. | Keeping a dedicated phone line open with Coinbase while looping across 9 currency pairs. | `airflow/dags/daily_candles_dag.py:74`, `dashboard/lakehouse/market_feed.py:8`, `dashboard/lakehouse/currency.py:45` |

---

**STOPPED AT STAGE 7:** Reply **`next`** to proceed to **Stage 8: Categorized Interview Question Bank (105+ Core Questions)** (with full 30–90s model answers, `file:line` citations, and follow-up probes).
