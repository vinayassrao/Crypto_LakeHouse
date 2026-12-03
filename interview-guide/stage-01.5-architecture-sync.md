# Stage 1.5 — Architecture Verification & Diagram Sync

This checkpoint builds a fresh, code-verified map of the running system, compares it against the original architecture diagram in `README.md:9-25`, and proposes a numbered canonical diagram (`1`–`15`, arrows `A`–`T`) for approval before Stages 2–11 proceed.

---

## PART A — Architectural Audit (Code First, Then Comparison)

### 1. Current Architecture Mapped Directly From Code, Config & Running Containers

Verified on the running local environment (`docker compose --profile web ps` + active host `python` workers + fresh source reads):

1. **External Integrations**
   - **Coinbase Exchange WebSocket** (`wss://ws-feed.exchange.coinbase.com`, `ingestion/settings.py:27`): Pushes live `match` JSON frames to `producer.py` (`ingestion/producer.py:69-109`).
   - **Coinbase Exchange & Public REST APIs:**
     - Historical daily candles (`https://api.exchange.coinbase.com/products/{pair}/candles?granularity=86400`, `airflow/dags/daily_candles_dag.py:58-67`).
     - Live spot ticker fallback (`https://api.exchange.coinbase.com/products/{pair}/ticker`, `dashboard/lakehouse/market_feed.py:12-32`).
     - USD exchange rates (`https://api.coinbase.com/v2/exchange-rates?currency=USD`, `dashboard/lakehouse/currency.py:126-142`).
   - **Optional Failure Webhook (`ALERT_WEBHOOK_URL`):** HTTP JSON `POST` invoked on Airflow task failure (`airflow/dags/alerting.py:24-35`).
   - **Prometheus / Metrics Scraper & Browser Clients:** Browser UI (`/, /live/, /analytics/, /pipeline/, /admin/`) uses Chart.js `4.4.4` (`dashboard/lakehouse/templates/lakehouse/base.html:9`); monitoring scrapers poll `GET /metrics/` (`dashboard/lakehouse/views.py:454-459`).

2. **Streaming Path (Host Python Workers + Docker Kafka)**
   - **`ingestion/producer.py` (`1-204`):** Reads `CRYPTO_PAIRS`, `WS_MODE` (`single` or `per_pair`), `PRODUCER_ACKS`, and `PRODUCER_RETRIES` from `ingestion/settings.py:26-33`. Maintains thread-safe sequence gap tracking (`SequenceTracker`, `ingestion/producer.py:29-46`), publishes `match` events to Kafka topic `trades.raw` (`ingestion/producer.py:107`), and handles `SIGINT`/`SIGTERM` cleanly (`ingestion/producer.py:169-200`). Running live as host Python processes during recon.
   - **Kafka Broker (`kafka`, `apache/kafka:3.8.0`):** Single-node KRaft container bound to port `9092` (`docker-compose.yml:2-16`).
   - **`ingestion/consumer.py` (`1-105`):** Consumer group `trade-loader` (`ingestion/consumer.py:60-68`) ensures `public.raw_trades` + index `idx_raw_trades_product_time` exist (`ingestion/consumer.py:18-44`) and inserts validated rows in batches controlled by `BATCH_COMMIT_SIZE` (`ingestion/consumer.py:71-101`).

3. **Batch Orchestration (Docker Airflow `2.9.0` + `airflow-db`)**
   - **`airflow` Container (`crypto-lakehouse-airflow:2.9.0`):** Custom image installing `dbt-postgres>=1.8,<2` on top of `apache/airflow:2.9.0` (`airflow/Dockerfile:1-3`), configured with `LocalExecutor`, `./airflow/dags:/opt/airflow/dags`, and `./dbt:/opt/airflow/dbt` on port `8080` (`docker-compose.yml:51-83`).
   - **`airflow-db` Container (`postgres:16`):** Separate Postgres instance storing Airflow DAG state and task logs (`docker-compose.yml:36-49`).
   - **`daily_candles` DAG (`airflow/dags/daily_candles_dag.py:94-115`):** Unpaused on creation (`is_paused_upon_creation=False`), batch-inserts daily candles into `public.raw_candles` via `execute_values` (`airflow/dags/daily_candles_dag.py:70-87`), then triggers `dbt_transform` via `TriggerDagRunOperator` (`airflow/dags/daily_candles_dag.py:111-115`).
   - **`dbt_transform` DAG (`airflow/dags/dbt_run_dag.py:8-29`):** Unpaused on creation (`is_paused_upon_creation=False`), executes `dbt run --profiles-dir . >> dbt test --profiles-dir .` (`airflow/dags/dbt_run_dag.py:21-29`). Both DAGs wire `"on_failure_callback": notify_failure` (`airflow/dags/alerting.py:24-35`).

4. **Data Stores & dbt ELT Layer (PostgreSQL + dbt)**
   - **Bronze (`public` schema):** `public.raw_trades` (`ingestion/consumer.py:18-31`) and `public.raw_candles` (`airflow/dags/daily_candles_dag.py:25-38`). In Compose, container `warehouse` is isolated under `profiles: ["docker-postgres"]` (`docker-compose.yml:18-34`) so host Postgres on port `5432` can serve `airflow` and `dashboard` via `host.docker.internal` without port conflict.
   - **Silver (`analytics` views, `dbt/dbt_project.yml:11-12`):** `stg_trades` (`dbt/models/staging/stg_trades.sql:1-23`) and `stg_candles` (`dbt/models/staging/stg_candles.sql:1-23`) deduplicate rows using `ROW_NUMBER()` and check `source freshness` (`dbt/models/staging/sources.yml:1-15`).
   - **Gold (`analytics` tables, `dbt/dbt_project.yml:13-14`):** `dim_pair` (`dbt/models/marts/dim_pair.sql:1-10`), `fact_trades` (`dbt/models/marts/fact_trades.sql:1-21`), `agg_hourly_ohlc` (`dbt/models/marts/agg_hourly_ohlc.sql:1-21`), `agg_daily_volume` (`dbt/models/marts/agg_daily_volume.sql:1-10`), and `reconciliation` (`dbt/models/marts/reconciliation.sql:1-35`). Marts `fact_trades` and `agg_hourly_ohlc` create composite lookup indexes via dbt `post_hook`.
   - **dbt Tests (`dbt/models/schema.yml:1-46`):** 13 `unique`, `not_null`, and `accepted_values` assertions.

5. **Web Serving, UI & CI (`dashboard/` + `.github/workflows/ci.yml`)**
   - **`dashboard` Container (`crypto-lakehouse-dashboard:latest`, `profiles: ["web"]`):** `dashboard/Dockerfile:1-18` runs `collectstatic` at build time and boots `migrate --noinput && gunicorn` (`--workers 3`) on port `8000` using `WhiteNoiseMiddleware` (`dashboard/config/settings.py:36`).
   - **Django Layered Design:** `dashboard/lakehouse/views.py:1-459` (HTML views, 10 `/api/*` endpoints, `/metrics/`) -> `dashboard/lakehouse/services.py:1-432` (FX conversion, live Postgres-stream vs Coinbase-spot fallback, normalized returns, Prometheus exposition) -> `dashboard/lakehouse/repository.py:1-339` (reads **both** `public.raw_trades` for live sub-second stream points and `analytics.*` for marts) + `dashboard/lakehouse/currency.py:1-144` + `dashboard/lakehouse/market_feed.py:1-32`. Unmanaged ORM models (`dashboard/lakehouse/models.py:4-50`) expose `DimPair` and `FactTrade` cleanly in read-only `/admin/` (`dashboard/lakehouse/admin.py:6-46`).
   - **CI (`github/workflows/ci.yml`):** Automated pipeline in `.github/workflows/ci.yml:1-26` + `pyproject.toml:1-3` running `ruff` lint, ingestion unit tests, and Django `lakehouse` tests on SQLite (`dashboard/config/settings.py:65-71`).

---

### 2. Git History Check: When the README Diagram Was Written & What Changed Since

- **Commit containing the old README diagram:** `30d5c3e1dd8b6df3314959afe5084f9f719774fe` (`chore: initial project skeleton`, dated `Wed Nov 25 09:45:52 2026 +0530`). Checking `git log -p -- README.md` confirms the diagram block (`README.md:9-25`) has remained completely untouched since that initial commit.
- **`git diff --stat 30d5c3e..HEAD` Summary:** **61 files changed (`+4,955` insertions, `-34` deletions)** across 12 commits after `30d5c3e`:
  1. `7080525`: Built `ingestion/producer.py`, `consumer.py`, `db.py`, `settings.py`, and initial `docker-compose.yml`.
  2. `1067f63`: Added `airflow/dags/daily_candles_dag.py` and the full `dbt/` staging + mart models + `schema.yml` tests.
  3. `bb1ea68`, `a3e48b5`, `10dfc3d`, `d589e3c`: Replaced earlier prototyping references with the full Django + PostgreSQL 4-tab web app, 10 JSON APIs, USD-pivot FX rate conversion, live Coinbase spot fallback, Chart.js interactive dashboard, custom `logo.jpg`, and GitHub Actions CI.
  4. `26cb2e9`: Refactored Django into `repository` / `services` / `currency` / `market_feed` layers, added SQL batching & DB indexes, and documented every function.
  5. `d59257a`, `d670f9a`: Added `airflow/Dockerfile` (`dbt-postgres`), `dbt_run_dag.py`, `alerting.py`, `dbt` `post_hook` indexes + `sources.yml` freshness, `WS_MODE=single|per_pair` + `SequenceTracker` locking + `SIGTERM` shutdown, `dashboard/Dockerfile` (`gunicorn` + `WhiteNoise`), `--profile web` / `--profile docker-postgres`, and `GET /metrics/`.
  6. `4a966ee`: Added `is_paused_upon_creation=False` on both DAGs, lead-pair comparison ordering, unfilled hero curves, `pyproject.toml`, CI Django test fix (`lakehouse`), `USER_GUIDE.md` runbook, and `INTERVIEW_GUIDE.md`.

---

### 3. Old README Diagram vs. Current Code Comparison Table

Summary of the `8` original nodes shown in commit `30d5c3e` (`README.md:9-25`, rendered visually in [Old README Architecture Diagram](#old-architecture-diagram-rendered-from-readme9-25) below):
- **Streaming lane:** `Coinbase WebSocket` -> `ingestion/producer.py` -> `Kafka (trades.raw)` -> `ingestion/consumer.py` -> `PostgreSQL (public.raw_*)`.
- **Batch & serving lane:** `Airflow DAG` (with a reversed leftward arrow toward `Coinbase REST candles`) -> `PostgreSQL` -> `dbt (staging views -> marts -> tests)` -> `Django + PostgreSQL (dashboard/)`.

| In my diagram (`README.md:9-25`) | In the current code | Status | `file:line` |
|---|---|---|---|
| `Coinbase WebSocket ──trades──▶ ingestion/producer.py` | Still uses Coinbase `matches` channel, enhanced with `WS_MODE=single\|per_pair` worker threads, `SequenceTracker` mutex lock, Kafka `acks=all`/`retries`, and `SIGTERM` socket close | **Changed (Enhanced)** | `ingestion/settings.py:27-32`, `ingestion/producer.py:29-200` |
| `Kafka (trades.raw)` | Runs in Docker `kafka` container (`apache/kafka:3.8.0`, KRaft `:9092`) | **Correct (Detail added)** | `docker-compose.yml:2-16` |
| `ingestion/consumer.py` -> `public.raw_*` | Uses consumer group `trade-loader`, creates `public.raw_trades` + `idx_raw_trades_product_time`, batches commits via `BATCH_COMMIT_SIZE` | **Changed (Enhanced)** | `ingestion/consumer.py:18-101`, `ingestion/settings.py:33` |
| `Coinbase REST candles ◀─daily─ Airflow DAG` | Backward arrow in old ASCII looked like Airflow pushed into Coinbase; Airflow actually **pulls** `/candles` from Coinbase REST and batch-inserts into `public.raw_candles` via `execute_values` | **Changed (Arrow fixed)** | `airflow/dags/daily_candles_dag.py:58-91` |
| Single `Airflow DAG` box | Custom `airflow/Dockerfile` (`airflow:2.9.0` + `dbt-postgres`) backed by `airflow-db` (`postgres:16`) runs **2 chained unpaused DAGs**: `daily_candles` triggering `dbt_transform` (`dbt run >> dbt test`) | **Changed (Expanded)** | `airflow/Dockerfile:1-3`, `docker-compose.yml:36-83`, `airflow/dags/daily_candles_dag.py:94-115`, `airflow/dags/dbt_run_dag.py:8-29` |
| *(Not in diagram)* | `on_failure_callback` webhook alerts (`ALERT_WEBHOOK_URL`) on both DAGs | **Missing** | `airflow/dags/alerting.py:9-35`, `airflow/dags/daily_candles_dag.py:103`, `airflow/dags/dbt_run_dag.py:17` |
| `PostgreSQL (warehouse db: public.raw_*)` | Splits Compose `warehouse` under `--profile docker-postgres` to avoid host port `5432` conflict (`host.docker.internal`); `dashboard` also reads **`public.raw_trades` directly** for sub-second live stream points | **Changed (Missing read arrow added)** | `docker-compose.yml:18-34`, `dashboard/lakehouse/repository.py:260-278`, `dashboard/lakehouse/services.py:378` |
| `dbt (analytics schema): staging (views) ─▶ marts (tables)` | Same Bronze -> Silver views (`ROW_NUMBER` dedup) -> Gold tables, now executed by Airflow `dbt_transform` with `post_hook` composite indexes on `fact_trades` and `agg_hourly_ohlc` | **Changed (Automated + Indexed)** | `dbt/models/staging/stg_trades.sql:1-23`, `dbt/models/marts/fact_trades.sql:1-7`, `dbt/models/marts/agg_hourly_ohlc.sql:1-7` |
| `dbt tests (gates)` | `schema.yml` (13 schema/data tests) **plus** `dbt source freshness` thresholds on `raw_trades` and `raw_candles` (`ingested_at`) | **Changed (Freshness added)** | `dbt/models/schema.yml:1-46`, `dbt/models/staging/sources.yml:1-15` |
| *(Not in diagram)* | Coinbase Spot Ticker API & USD FX Exchange-Rates API called directly by Django (`market_feed.py`, cached `currency.py`) | **Missing** | `dashboard/lakehouse/market_feed.py:12-32`, `dashboard/lakehouse/currency.py:115-144` |
| `Django + PostgreSQL (dashboard/): Web UI + JSON API + Read-Only Admin` | Serves as `dashboard` Docker container (`Gunicorn` 3 workers + `WhiteNoise` compressed static assets, port `8000`) layered as `views` -> `services` -> `repository`/`currency` -> `models`; exposes 4 interactive tabs + 10 JSON APIs + `/admin/` + **`GET /metrics/`** (Prometheus); Browser runs Chart.js `4.4.4` + AJAX `fetch` polling | **Changed (Layered + Prometheus + Dockerized)** | `dashboard/Dockerfile:1-18`, `dashboard/config/settings.py:34-108`, `dashboard/lakehouse/urls.py:7-23`, `dashboard/lakehouse/views.py:124-459` |

---

## PART B — Old vs. Proposed Updated Architecture Diagram

### Old Architecture Diagram (Rendered From `README.md:9-25`)

*Reason labels: kept faithful to commit `30d5c3e` [From commits/docs].*

![Old README Architecture Diagram](assets/diagrams/00-old-readme-architecture.png)

> **Simple Explanation (Explain Like I'm 10):** Think of this early `8`-box drawing as the very first rough map drawn on Day 1 (`commit 30d5c3e`). It shows trades coming in at the top and daily candles below, **but notice two bugs**: the orange `daily` arrow points backwards toward Coinbase (as if Airflow sent candles out instead of downloading them), and half the real project—the second `dbt_transform` robot, `airflow-db`, live shortcuts, failure bells, and Prometheus gauges—isn't even drawn yet!

**Detailed Explanation (Step-by-Step):**
1. **Top Streaming Line (`Coinbase WebSocket -> producer.py -> Kafka -> consumer.py -> PostgreSQL`):** Correctly shows live market ticks flowing through Python workers and Kafka (`trades.raw`) into Bronze landing tables (`public.raw_*`), though it omitted `WS_MODE`, `SequenceTracker`, `SIGTERM` flushing, and `BATCH_COMMIT_SIZE`.
2. **Dashed Orange Left Arrow (`Airflow DAG -> Coinbase REST /candles`, marked `daily`):** Historical directional error in commit `30d5c3e`—visually implied Airflow pushed data left toward Coinbase instead of pulling `/candles` inward into `raw_candles`.
3. **Bottom Transformation & Serving Stack (`PostgreSQL -> dbt -> Django`):** Showed `staging` views feeding `marts` tables and `dbt tests`, then Django reading gold tables, **while completely omitting** `dbt_transform` chaining (`Arrow G`), `airflow-db` (`Box 7`), sub-second `public.raw_trades` live reads (`Arrow N`), Coinbase Spot/FX REST fetches (`Arrow P`), Gunicorn/WhiteNoise serving (`Box 13`), failure webhook alerts (`Box 15`), and `/metrics/` scraping (`Arrow T`).

### Proposed Updated Architecture Diagram (Source of Truth From Current Code)

*Every box (`1`–`15`) and arrow (`A`–`T`) maps directly to verified files/services below [From commits/docs]:*

```mermaid
flowchart TB
    subgraph EXT["External Market Sources"]
        direction LR
        B1["1. Coinbase WebSocket<br/>wss://ws-feed.exchange.coinbase.com"]
        B2["2. Coinbase REST APIs<br/>candles, ticker, USD FX rates"]
    end

    subgraph STREAM["Streaming Path (Host Python + Docker Kafka)"]
        B3["3. ingestion/producer.py<br/>WS_MODE, SequenceTracker, SIGTERM"]
        B4["4. Kafka (trades.raw)<br/>apache/kafka:3.8.0 KRaft :9092"]
        B5["5. ingestion/consumer.py<br/>group trade-loader, BATCH_COMMIT_SIZE"]
        B3 -->|B: JSON acks=all| B4
        B4 -->|C: consumer poll| B5
    end

    subgraph ORCH["Batch Orchestration (Docker Airflow 2.9)"]
        B6["6. Airflow: daily_candles<br/>execute_values backfill :8080"]
        B8["8. Airflow: dbt_transform<br/>dbt run then dbt test"]
        B7["7. airflow-db<br/>postgres:16 metadata"]
        B6 -->|G: TriggerDagRun| B8
        B6 -->|H: DAG state| B7
        B8 -->|I: DAG state| B7
    end

    subgraph WH["Warehouse & ELT (PostgreSQL + dbt)"]
        B9["9. Postgres Bronze: public.raw_*<br/>raw_trades, raw_candles + indexes"]
        B10["10. dbt Silver: stg_* Views<br/>ROW_NUMBER dedup + freshness"]
        B11["11. dbt Gold: analytics.* Tables<br/>dim_pair, fact_trades, agg_*, reconciliation"]
        B12["12. dbt Quality Gates<br/>13 schema tests + freshness"]
        B9 -->|K: source views| B10
        B10 -->|L: ref marts + post_hook| B11
        B11 -->|M: schema tests| B12
    end

    subgraph SERVE["Serving & Observability"]
        B13["13. Django + Gunicorn + WhiteNoise<br/>views -> services -> repo / currency :8000"]
        B14["14. Browser UI + Chart.js<br/>4 Tabs, AJAX polling & /admin/"]
        B15["15. Observability<br/>ALERT_WEBHOOK_URL & Prometheus"]
        B13 <-->|Q: HTML & JSON /api/*| B14
        B15 -->|T: GET /metrics/| B13
    end

    B1 -->|A: match JSON| B3
    B2 -->|E: GET candles| B6
    B2 -->|P: spot ticker & FX| B13
    B5 -->|D: INSERT raw_trades| B9
    B6 -->|F: INSERT raw_candles| B9
    B8 -->|J: dbt run & test| B10
    B9 -->|N: live raw_trades| B13
    B11 -->|O: analytics.* SQL & ORM| B13
    B6 -->|R: fail webhook POST| B15
    B8 -->|S: fail webhook POST| B15
```

![Proposed Updated Architecture Diagram](assets/diagrams/02-architecture-components.png)

> **Simple Explanation (Explain Like I'm 10):** Read this blueprint from **top to bottom like a five-story factory**. **Floor 1 (top)** is Coinbase outside the building sending live trades (`1`) and daily price books (`2`). **Floor 2** splits the work into two teams: a **green non-stop conveyor belt (`3–5`)** catching live ticks every second, and an **Airflow scheduler office (`6–8`)** collecting nightly snapshots and triggering our cleaner robot. **Floor 3 (blue)** is the PostgreSQL storage vault (`9`) feeding Silver clean views (`10`), Gold summary tables (`11`), and `13` data quality inspectors (`12`). **Floor 4 (bottom)** is our Django storefront (`13`) painting interactive charts (`14`), ringing failure alarms, and sharing vitals with Prometheus (`15`).

**Detailed Explanation (Step-by-Step):**
1. **Zone 1 — External Sources (`Boxes 1–2`):** `Box 1` (`wss://ws-feed.exchange.coinbase.com`, `ingestion/settings.py:27`) streams continuous trades (`Arrow A`), while `Box 2` provides `/candles`, `/ticker`, and `/v2/exchange-rates` (`Arrows E, P`).
2. **Zone 2a — Streaming Lane (`Boxes 3–5`):** `ingestion/producer.py:1-204` (`Box 3`) tracks per-pair sequence gaps with a thread lock and publishes to Kafka (`apache/kafka:3.8.0` KRaft `:9092`, `Box 4`, `Arrow B` with `acks=all`). `ingestion/consumer.py:1-105` (`Box 5`, group `trade-loader`) polls batches (`Arrow C`) and executes SQL `INSERT` batches (`Arrow D`).
3. **Zone 2b — Batch Orchestration (`Boxes 6–8`):** `daily_candles` (`Box 6`, `airflow/dags/daily_candles_dag.py:1-115`) runs `@daily`, unpacks Coinbase arrays, loads `raw_candles` via `execute_values` (`Arrow F`), triggers `dbt_transform` (`Box 8`, `airflow/dags/dbt_run_dag.py:1-29`, `Arrow G`), and both persist scheduler metadata inside `airflow-db` (`Box 7`, `Arrows H, I`).
4. **Zone 3 — Warehouse Medallion & Quality (`Boxes 9–12`):** Raw append-only Bronze tables (`Box 9`) feed Silver deduplication views (`Box 10`: `stg_trades` `ROW_NUMBER` ASC, `stg_candles` DESC, `Arrow K`), indexed Gold marts (`Box 11`: `dim_pair`, `fact_trades`, `agg_hourly_ohlc`, `agg_daily_volume`, `reconciliation`, `Arrow L`), and `13` schema/freshness gates (`Box 12`, `Arrow M`, `dbt/models/schema.yml:1-46`) triggered by `dbt run >> dbt test` (`Arrow J`).
5. **Zone 4 — Web Serving & Observability (`Boxes 13–15`):** `Django + Gunicorn + WhiteNoise` (`Box 13`, `:8000`) queries Bronze (`Arrow N`, `<= 120s` live), Gold/Silver (`Arrow O`), and Coinbase Spot/FX (`Arrow P`) to power 4 Chart.js tabs + JSON APIs + read-only `/admin/` (`Box 14`, `Arrow Q`). Failures post JSON webhooks (`Arrows R, S`, `Box 15`), and Prometheus polls `/metrics/` (`Arrow T`).

### Numbered Box & Arrow Legend (Preview Before Approval)

- **Boxes `1`–`2` (External):** Coinbase WebSocket (`ingestion/settings.py:27`) & Coinbase REST APIs (`airflow/dags/daily_candles_dag.py:60`, `dashboard/lakehouse/market_feed.py:16`, `dashboard/lakehouse/currency.py:128`).
- **Boxes `3`–`5` (Streaming):** `producer.py` -> `Kafka (trades.raw)` -> `consumer.py`.
- **Boxes `6`–`8` (Airflow):** `daily_candles` (`airflow/dags/daily_candles_dag.py:94-115`), `airflow-db` (`docker-compose.yml:36-49`), `dbt_transform` (`airflow/dags/dbt_run_dag.py:8-29`).
- **Boxes `9`–`12` (Lakehouse ELT):** `public.raw_*` Bronze -> `stg_*` Silver views -> `analytics.*` Gold tables -> `dbt` schema & freshness gates.
- **Boxes `13`–`15` (Serving & Observability):** `Django + Gunicorn + WhiteNoise` -> `Browser UI + Chart.js` (`base.html` & 4 tab templates) & `Observability` (`ALERT_WEBHOOK_URL` webhook receiver & Prometheus scraper calling `/metrics/`).
- **Rationale Notes `[Inferred]` vs `[From commits/docs]`:**
  - *Direct `public.raw_trades` read from Box `9` -> Box `13` (`N`)*: Added so Live Stream / Overview show sub-second ticks without waiting for daily/manual `dbt run` `[Inferred from services.py:378-395 and repository.py:260-278]`. *(Added to Stage 10 Questions for the author.)*
  - *Host Python ingestion vs Docker Kafka/Airflow/Dashboard*: Keeping `producer.py`/`consumer.py` on host `.venv` while containerizing Kafka/Airflow/Dashboard keeps Compose clean while supporting `docker compose --profile web up -d` `[From commits/docs: README.md:65-97, docker-compose.yml:1-106]`.

### New Terms Introduced in Stage 1.5

- **Orchestration Metadata Database (`airflow-db`):** Separate internal database tracking DAG schedules, run IDs, and task retries cleanly outside the analytics warehouse (`docker-compose.yml:36-49`).
- **Direct Raw-Table Live Read:** Reading un-deduplicated Bronze rows (`public.raw_trades`) straight from Django when low latency matters more than Silver/Gold transformations (`dashboard/lakehouse/repository.py:260-278`).

---

**STOPPED AT STAGE 1.5 PART B:** Reply **`approved`** to lock Diagram `1`–`15` (`A`–`T`) and continue with **Stage 2: The Big Picture**, or share any edits you want made to the boxes/arrows first.
