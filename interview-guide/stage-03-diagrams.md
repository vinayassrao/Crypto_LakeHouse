# Stage 3 — Complete Diagram Pack

Every diagram below maps directly to the **approved numbered boxes (`1`–`15`) and arrows (`A`–`T`)** from Stage 1.5 ([`stage-01.5-architecture-sync.md`](stage-01.5-architecture-sync.md)). All Mermaid sources are saved in `interview-guide/assets/diagrams/*.mmd` and rendered to PNG using `mmdc`.

---

## 3a. System Context Diagram (`01-system-context`)

```mermaid
flowchart LR
    DEV["Developer / Operator<br/>CLI & Docker Compose"] -->|Runs ingestion & dbt| SYS["Crypto Market Data Lakehouse<br/>Boxes 3 to 13"]
    USER["Analyst / Interviewer<br/>14. Browser UI + Chart.js"] <-->|Arrow Q: HTTP :8000 / :8080| SYS
    GH["GitHub Actions CI<br/>lint-and-test"] -->|Push / PR checks| SYS
    CBWS["1. Coinbase WebSocket<br/>wss://ws-feed.exchange.coinbase.com"] -->|Arrow A: match frames| SYS
    CBREST["2. Coinbase REST APIs<br/>candles, spot ticker, FX rates"] -->|Arrows E & P: HTTPS JSON| SYS
    SYS -->|Arrows R & S: fail webhook POST| WH["15. Alert Receiver<br/>ALERT_WEBHOOK_URL"]
    PROM["15. Prometheus Scraper"] -->|Arrow T: GET /metrics/| SYS
```

![System Context Diagram](assets/diagrams/01-system-context.png)

> **Simple Explanation (Explain Like I'm 10):** Think of the big green center card (`Boxes 3–13`) as a busy pizza kitchen, and every box on the left or right as people standing *outside* the counter. On the **left**, Coinbase delivers fresh ingredients every second (`1. WebSocket`) and daily price books (`2. REST`), a developer operates the kitchen (`CLI & Compose`), and a recipe inspector (`GitHub Actions CI`) checks code edits. On the **right**, visitors look at live charts (`14. Browser UI`), an emergency bell rings if anything breaks (`15. Alert Receiver`), and a health meter counts dishes (`15. Prometheus`).

**Detailed Explanation (Step-by-Step):**
1. **Inbound External Market Feeds (`Boxes 1 & 2` -> Core Lakehouse):** `Box 1` (`Coinbase WebSocket`, `ingestion/settings.py:27`) pushes real-time `match` frames over **Arrow `A`**, while `Box 2` (`Coinbase REST APIs`) serves daily historical candles, live spot bid/ask fallback, and USD exchange rates over **Arrows `E` & `P`**.
2. **Human Operator & Automation Boundaries (Bottom Left):** Developers launch host `.venv` ingestion workers and Compose services (`CLI & Compose`), while `GitHub Actions CI` (`.github/workflows/ci.yml:1-26`) runs `ruff check`, `6` mocked ingestion unit tests, and `10` SQLite Django tests on every push or PR.
3. **Interactive Consumers & Observability (`Boxes 14 & 15`, Right):** Analysts interact bidirectionally over **Arrow `Q`** with Django (`:8000`) and Airflow (`:8080`). On task failure, Airflow fires sanitized webhooks over **Arrows `R`/`S`** (`airflow/dags/alerting.py:24-35`), while Prometheus scrapes `/metrics/` over **Arrow `T`** (`dashboard/lakehouse/views.py:454-459`).

**Files each box maps to:**
- **Crypto Market Data Lakehouse (`Boxes 3–13`):** `ingestion/`, `airflow/`, `dbt/`, `dashboard/`, `docker-compose.yml:1-109`
- **Box `1` Coinbase WebSocket:** `ingestion/settings.py:27`, `ingestion/producer.py:140-150`
- **Box `2` Coinbase REST APIs:** `airflow/dags/daily_candles_dag.py:58-67`, `dashboard/lakehouse/market_feed.py:12-32`, `dashboard/lakehouse/currency.py:126-136`
- **Box `14` Browser UI + Chart.js:** `dashboard/lakehouse/templates/lakehouse/*.html`
- **Box `15` Observability:** `airflow/dags/alerting.py:24-35`, `dashboard/lakehouse/views.py:454-459`
- **GitHub Actions CI:** `.github/workflows/ci.yml:1-26`

**Quick memory summary (4 external actors -> core lakehouse `Boxes 3–13`):**
- **Inbound feeds:** Coinbase WS (`Box 1`, Arrow `A`) + Coinbase REST (`Box 2`, Arrows `E`/`P`)
- **Dev & CI triggers:** Local CLI / Docker Compose (`producer.py`, `consumer.py`, `up`) + GitHub Actions CI (`ci.yml`)
- **Outbound interfaces:** Bidirectional Browser UI + `/api/*` (`Box 14`, Arrow `Q`) and Alerts + Prometheus `/metrics/` (`Box 15`, Arrows `R`/`S`/`T`)

---

## 3b. Architecture / Component Diagram (`02-architecture-components` — Approved Canonical Stage 1.5 Diagram)

Per Plan Amendment 3, Stage 3b reuses the approved Stage 1.5 diagram directly without inventing a separate version.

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

![Approved Architecture Diagram](assets/diagrams/02-architecture-components.png)

> **Simple Explanation (Explain Like I'm 10):** Read this blueprint from **top to bottom like a five-story factory**. **Floor 1 (top)** is Coinbase outside the building sending live trades (`1`) and daily price books (`2`). **Floor 2** splits the work into two teams: a **green non-stop conveyor belt (`3–5`)** catching live ticks every second, and an **Airflow scheduler office (`6–8`)** collecting nightly snapshots and triggering our cleaner robot. **Floor 3 (blue)** is the PostgreSQL storage vault (`9`) feeding Silver clean views (`10`), Gold summary tables (`11`), and `13` data quality inspectors (`12`). **Floor 4 (bottom)** is our Django storefront (`13`) painting interactive charts (`14`), ringing failure alarms, and sharing vitals with Prometheus (`15`).

**Detailed Explanation (Step-by-Step):**
1. **Zone 1 — External Sources (`Boxes 1–2`):** `Box 1` (`wss://ws-feed.exchange.coinbase.com`, `ingestion/settings.py:27`) streams continuous trades (`Arrow A`), while `Box 2` provides `/candles`, `/ticker`, and `/v2/exchange-rates` (`Arrows E, P`).
2. **Zone 2a — Streaming Lane (`Boxes 3–5`):** `ingestion/producer.py:1-204` (`Box 3`) tracks per-pair sequence gaps with a thread lock and publishes to Kafka (`apache/kafka:3.8.0` KRaft `:9092`, `Box 4`, `Arrow B` with `acks=all`). `ingestion/consumer.py:1-105` (`Box 5`, group `trade-loader`) polls batches (`Arrow C`) and executes SQL `INSERT` batches (`Arrow D`).
3. **Zone 2b — Batch Orchestration (`Boxes 6–8`):** `daily_candles` (`Box 6`, `airflow/dags/daily_candles_dag.py:1-115`) runs `@daily`, unpacks Coinbase arrays, loads `raw_candles` via `execute_values` (`Arrow F`), triggers `dbt_transform` (`Box 8`, `airflow/dags/dbt_run_dag.py:1-29`, `Arrow G`), and both persist scheduler metadata inside `airflow-db` (`Box 7`, `Arrows H, I`).
4. **Zone 3 — Warehouse Medallion & Quality (`Boxes 9–12`):** Raw append-only Bronze tables (`Box 9`) feed Silver deduplication views (`Box 10`: `stg_trades` `ROW_NUMBER` ASC, `stg_candles` DESC, `Arrow K`), indexed Gold marts (`Box 11`: `dim_pair`, `fact_trades`, `agg_hourly_ohlc`, `agg_daily_volume`, `reconciliation`, `Arrow L`), and `13` schema/freshness gates (`Box 12`, `Arrow M`, `dbt/models/schema.yml:1-46`) triggered by `dbt run >> dbt test` (`Arrow J`).
5. **Zone 4 — Web Serving & Observability (`Boxes 13–15`):** `Django + Gunicorn + WhiteNoise` (`Box 13`, `:8000`) queries Bronze (`Arrow N`, `<= 120s` live), Gold/Silver (`Arrow O`), and Coinbase Spot/FX (`Arrow P`) to power 4 Chart.js tabs + JSON APIs + read-only `/admin/` (`Box 14`, `Arrow Q`). Failures post JSON webhooks (`Arrows R, S`, `Box 15`), and Prometheus polls `/metrics/` (`Arrow T`).

**Files each box maps to:**
- **Box `1`:** `ingestion/settings.py:27`, `ingestion/producer.py:69-77`
- **Box `2`:** `airflow/dags/daily_candles_dag.py:60`, `dashboard/lakehouse/market_feed.py:16`, `dashboard/lakehouse/currency.py:128`
- **Box `3`:** `ingestion/producer.py:1-204`, `ingestion/settings.py:15-32`
- **Box `4`:** `docker-compose.yml:2-16`
- **Box `5`:** `ingestion/consumer.py:1-105`, `ingestion/db.py:10-18`, `ingestion/settings.py:33`
- **Box `6`:** `airflow/dags/daily_candles_dag.py:1-115`
- **Box `7`:** `docker-compose.yml:36-49`, `docker-compose.yml:65`
- **Box `8`:** `airflow/Dockerfile:1-3`, `airflow/dags/dbt_run_dag.py:1-29`
- **Box `9`:** `ingestion/consumer.py:18-31`, `airflow/dags/daily_candles_dag.py:25-38`, `docker-compose.yml:18-34`
- **Box `10`:** `dbt/models/staging/stg_trades.sql:1-23`, `dbt/models/staging/stg_candles.sql:1-23`, `dbt/models/staging/sources.yml:1-15`
- **Box `11`:** `dbt/models/marts/dim_pair.sql:1-10`, `dbt/models/marts/fact_trades.sql:1-21`, `dbt/models/marts/agg_hourly_ohlc.sql:1-21`, `dbt/models/marts/agg_daily_volume.sql:1-10`, `dbt/models/marts/reconciliation.sql:1-35`
- **Box `12`:** `dbt/models/schema.yml:1-46`, `dbt/models/staging/sources.yml:6-15`
- **Box `13`:** `dashboard/Dockerfile:1-18`, `dashboard/config/settings.py:1-110`, `dashboard/lakehouse/{views,services,repository,currency,market_feed,models,urls}.py`
- **Box `14`:** `dashboard/lakehouse/templates/lakehouse/{base,overview,live,analytics,pipeline}.html`
- **Box `15`:** `airflow/dags/alerting.py:9-35`, `dashboard/lakehouse/services.py:398-432`, `dashboard/lakehouse/views.py:454-459`

**Compressed 6-Box Whiteboard Visual:**

![6-Box Whiteboard View](assets/diagrams/whiteboard-6box.png)

> **Simple Explanation (Explain Like I'm 10):** Instead of trying to draw all `15` boxes under interview pressure, fold them into these `6` big Lego blocks you can sketch in 60 seconds: live coin ticks fly across the **top green stream belt (`3–5 -> 9–12`)**, daily candles + dbt triggers run through the **middle scheduler (`6–8`)**, cleaned metrics feed the **bottom Django & Chart.js storefront (`13–14`)** (using `<= 120s` Bronze `Arrow N` or `Spot REST Arrow P` for live ticks), and **Observability (`15`)** handles failure alerts and Prometheus `/metrics/`.

**Detailed Explanation (Step-by-Step):**
1. **Ingestion Cluster (`Boxes 1–2 -> 3–5 & 6–8`):** Left-most Coinbase card splits live `matches` WebSocket (`Arrow A`) into `Kafka Stream Path (3–5: producer -> trades.raw -> consumer, SequenceTracker, acks=all, batched commits)` and daily `REST /candles` (`Arrow E`) into `Airflow Batch + dbt DAGs (6–8: daily_candles -> TriggerDagRunOperator -> dbt_transform)`.
2. **Warehouse & ELT Cluster (`Boxes 9–12 -> Postgres + dbt ELT`):** Absorbs streaming raw trades (`Arrow D`) and daily candles (`Arrow F`), deduplicates via Silver views (`stg_* ROW_NUMBER`), materializes indexed Gold marts + `reconciliation` (`OK / DIVERGENT / NO_STREAM_DATA`), and runs `13 schema.yml` + SLA tests (`Arrow J`).
3. **Serving & Observability Cluster (`Boxes 13–14 & 15`):** `Django + Gunicorn + Chart.js UI` reads Gold/Silver marts (`Arrow O`) for analytics, Bronze (`Arrow N`, `<= 120s`) or Coinbase Spot (`Arrow P`, `+ 300s FX cache`) for live cards, and exposes `4` tabs, `10` JSON APIs, `/admin/`, `/api/health/` (`200/503`), and `/metrics/` (`Arrow T`) while Airflow callbacks send failure JSON webhooks (`Arrows R, S`).

---

## 3c. Folder & Module Map (`03-folder-module-map`)

```mermaid
flowchart LR
    ROOT["Repo Root<br/>docker-compose.yml, pyproject.toml,<br/>requirements.txt, .env.example"]
    ROOT --> ING["ingestion/ (Boxes 3, 5)<br/>settings.py, db.py, producer.py,<br/>consumer.py, tests.py"]
    ROOT --> AIR["airflow/ (Boxes 6, 8, 15)<br/>Dockerfile + dags/: daily_candles,<br/>dbt_run_dag, alerting.py"]
    ROOT --> DBT["dbt/ (Boxes 10, 11, 12)<br/>dbt_project.yml, profiles.yml,<br/>staging/*, marts/*, schema.yml"]
    ROOT --> DASH["dashboard/ (Box 13, 14)<br/>Dockerfile, manage.py, config/*,<br/>lakehouse/*, templates/*"]
    ROOT --> CI[".github/workflows/<br/>ci.yml"]
    ROOT --> DOCS["docs/ + interview-guide/<br/>USER_GUIDE.md, stages, assets"]
```

![Folder and Module Map](assets/diagrams/03-folder-module-map.png)

> **Simple Explanation (Explain Like I'm 10):** Think of the left green card (`Crypto Lakehouse/`) as the front lobby of an office building holding the house rules (`docker-compose.yml`, `pyproject.toml`, `requirements.txt`, `.env.example`), and each of the six cards on the right as a dedicated department room: `ingestion/` runs the live radio listeners (`Boxes 3, 5`), `airflow/` runs the daily alarm clocks (`Boxes 6, 8, 15`), `dbt/` holds all SQL recipes (`Boxes 10–12`), `dashboard/` builds the web charts (`Boxes 13–14`), `.github/workflows/` runs automatic safety tests, and `docs/` + `interview-guide/` stores every guide and diagram.

**Detailed Explanation (Step-by-Step):**
1. **Repo Root Configuration:** Root config binds services together—`docker-compose.yml:1-109` defines containers/profiles, `pyproject.toml:1-3` sets Ruff rules, `requirements.txt:1-10` pins runtime libraries, and `.env.example:1-15` documents all `15` environment keys.
2. **Core Runtime Directories (`ingestion/`, `airflow/`, `dbt/`, `dashboard/`):** `ingestion/` implements host `.venv` Kafka workers and `6` unit tests (`ingestion/tests.py:1-100`); `airflow/` packages `airflow:2.9.0` + `dbt-postgres` alongside both DAGs and webhook alerting; `dbt/` defines `staging/` views, `sources.yml` freshness SLA, `marts/` with `post_hook` indexes, and `13` tests; `dashboard/` organizes Django SOLID layers (`views -> services -> repository / currency / market_feed`) plus Chart.js templates and Gunicorn Dockerfile.
3. **CI & Documentation Boundaries (`.github/workflows/`, `docs/`, `interview-guide/`):** `.github/workflows/ci.yml:1-26` gates pushes/PRs using SQLite test mode, while `docs/` (`USER_GUIDE.md`) and `interview-guide/` organize setup instructions, architecture chapters, screenshots, diagrams, and PDF exports cleanly away from application runtime code.

**Files each box maps to:**
- **Repo Root:** `docker-compose.yml:1-109`, `pyproject.toml:1-3`, `requirements.txt:1-10`, `.env.example:1-15`
- **`ingestion/`:** `ingestion/settings.py:1-33`, `ingestion/db.py:1-18`, `ingestion/producer.py:1-204`, `ingestion/consumer.py:1-105`, `ingestion/tests.py:1-100`
- **`airflow/`:** `airflow/Dockerfile:1-3`, `airflow/dags/daily_candles_dag.py:1-115`, `airflow/dags/dbt_run_dag.py:1-29`, `airflow/dags/alerting.py:1-35`
- **`dbt/`:** `dbt/dbt_project.yml:1-14`, `dbt/profiles.yml:1-12`, `dbt/models/staging/*`, `dbt/models/marts/*`, `dbt/models/schema.yml:1-46`
- **`dashboard/`:** `dashboard/Dockerfile:1-18`, `dashboard/manage.py:1-22`, `dashboard/config/*`, `dashboard/lakehouse/*`
- **`.github/` & Docs:** `.github/workflows/ci.yml:1-26`, `docs/USER_GUIDE.md:1-204`, `interview-guide/README.md`

**Whiteboard version (draw from memory):**
```text
Crypto Lakehouse/
 ├── ingestion/  ──▶ Real-time WS -> Kafka -> Postgres (Boxes 3, 5)
 ├── airflow/    ──▶ Batch REST + dbt DAG trigger     (Boxes 6, 8, 15)
 ├── dbt/        ──▶ SQL Silver views & Gold marts    (Boxes 10-12)
 ├── dashboard/  ──▶ Django + Templates + Chart.js    (Boxes 13-14)
 └── .github/    ──▶ Ruff + Unittest + Django SQLite CI
```

---

## 3d. Key Sequence Diagrams (`04a`, `04b`, `04c`)

### Sequence 1: Live Trade Ingestion & Real-Time Fallback (`04a-seq-live-stream`)

```mermaid
sequenceDiagram
    autonumber
    participant CB as 1. Coinbase WS / 2. Spot REST
    participant PR as 3. producer.py
    participant KF as 4. Kafka (trades.raw)
    participant CN as 5. consumer.py
    participant PG as 9. Bronze raw_trades
    participant DJ as 13. Django /api/live/
    participant UI as 14. Browser UI (live.html)

    CB->>PR: Arrow A: match JSON frame
    PR->>PR: SequenceTracker.observe()
    PR->>KF: Arrow B: send JSON (acks=all)
    CN->>KF: Arrow C: poll group trade-loader
    CN->>PG: Arrow D: INSERT raw_trades + commit
    UI->>DJ: Arrow Q: GET /api/live/?pair=BTC-USD&source=auto
    DJ->>PG: Arrow N: SELECT last 60 raw_trades
    alt Latest row age <= 120s
        DJ-->>UI: Arrow Q: source = postgres_stream
    else Stream stale or source=coinbase
        DJ->>CB: Arrow P: GET /products/BTC-USD/ticker
        CB-->>DJ: Spot price + bid/ask
        DJ-->>UI: Arrow Q: source = coinbase_ticker
    end
```

![Live Stream Sequence Diagram](assets/diagrams/04a-seq-live-stream.png)

> **Simple Explanation (Explain Like I'm 10):** Read this comic strip from step `1` down to step `11` to see why the **Live Stream** chart never freezes. **Steps `1–5`** show trades racing non-stop from Coinbase through Kafka into Postgres Bronze (`raw_trades`). **Steps `6–7`** happen every few seconds when your browser asks Django *'What is the latest price?'* Look at the two shaded decision boxes: if a trade landed in the last **2 minutes (`<= 120s`, green box `8`)**, Django shows our own live stream (`postgres_stream`). If our worker is paused (**orange box `9–11`**), Django calls Coinbase's public spot ticker (`Arrow P`) so the line keeps moving!

**Detailed Explanation (Step-by-Step):**
1. **Continuous Streaming Loop (Steps `1–5`):** Coinbase WS emits a `match` JSON frame (`Arrow A`); `producer.py` calls `SequenceTracker.observe()` under a mutex lock to log sequence gaps (`ingestion/producer.py:29-46`) and publishes to `trades.raw` with `acks=all` (`Arrow B`); `consumer.py` polls group `trade-loader` (`Arrow C`) and commits batches into `public.raw_trades` (`Arrow D`, `ingestion/consumer.py:89-99`).
2. **UI Polling Request & Bronze Check (Steps `6–7`):** `dashboard/lakehouse/templates/lakehouse/live.html:152-221` uses `AbortController` polling (`2s/5s/10s`) across **Arrow `Q`** to hit `/api/live/?pair=BTC-USD&source=auto` (`dashboard/lakehouse/views.py:437-451`). `services.get_live_stream_snapshot` queries the newest `60` rows via **Arrow `N`** (`dashboard/lakehouse/repository.py:260-278`).
3. **120-Second Hybrid Freshness Branch (Steps `8–11`):** In `_resolve_latest_tick` (`dashboard/lakehouse/services.py:328-363`), if newest `event_time` age is `<= 120s` (when `source=auto`), Django returns real sub-second DB ticks labeled `source = "postgres_stream"` (Step `8`). When stream age exceeds `120s` or `source=coinbase`, Django calls `market_feed.fetch_coinbase_ticker` over **Arrow `P`** (`GET /products/BTC-USD/ticker`, Steps `9–10`) and returns `source = "coinbase_ticker"` (Step `11`, or `postgres_cached` if REST fails).

**Files each participant maps to:**
- **`1. Coinbase WS / 2. Spot REST`:** `ingestion/settings.py:27`, `dashboard/lakehouse/market_feed.py:16`
- **`3. producer.py`:** `ingestion/producer.py:80-109`
- **`4. Kafka`:** `docker-compose.yml:2-16`
- **`5. consumer.py`:** `ingestion/consumer.py:71-101`
- **`9. Bronze raw_trades`:** `ingestion/consumer.py:18-31`
- **`13. Django /api/live/`:** `dashboard/lakehouse/views.py:437-451`, `dashboard/lakehouse/services.py:280-395`, `dashboard/lakehouse/repository.py:260-278`
- **`14. Browser UI`:** `dashboard/lakehouse/templates/lakehouse/live.html:152-221`

**Quick memory path (write & hybrid read):**
- **Write path:** `[1. WS] -(A)-> [3. Producer] -(B)-> [4. Kafka] -(C)-> [5. Consumer] -(D)-> [9. raw_trades]`
- **Hybrid read path:** `[14. UI] -(Q: /api/live/)-> [13. Django]` -> `[9. raw_trades]` (`<=120s`, Arrow `N`) else fallback to `[2. Coinbase Spot]` (Arrow `P`) *(visual tree: [`whiteboard-ajax-hybrid.png`](assets/diagrams/whiteboard-ajax-hybrid.png))*

### Sequence 2: Analytics Zoom / Hourly OHLC AJAX Update (`04b-seq-analytics-ajax`)

*(Reused identically from Stage 2 [`stage-02-big-picture.md`](stage-02-big-picture.md#3-end-to-end-trace-of-one-real-user-action).)*

```mermaid
sequenceDiagram
    autonumber
    participant UI as 14. Browser UI + Chart.js (analytics.html)
    participant DJ as 13. Django views -> services -> repository
    participant FX as 2. Coinbase REST APIs (FX cache)
    participant WH as 10. Silver stg_candles / 9. Bronze raw_candles

    UI->>UI: Click 1W zoom button<br/>zoomControls handler
    UI->>DJ: Arrow Q: GET /api/candles/?pair=BTC-USD&days=7&currency=INR
    DJ->>DJ: urls.py -> views.candles_api<br/>_selected_pair & _parse_int_param
    alt FX cache expired (> 300s)
        DJ->>FX: Arrow P: GET /v2/exchange-rates?currency=USD
        FX-->>DJ: JSON USD FX rates (cached under _FX_LOCK)
    end
    DJ->>WH: SQL SELECT day, open, high, low, close, volume ORDER BY day DESC LIMIT 7
    WH-->>DJ: Arrow K/O: 7 deduplicated candle rows
    DJ->>DJ: rows.reverse(), convert USD to INR,<br/>serialize JsonResponse
    DJ-->>UI: Arrow Q: 200 OK JsonResponse (pair, days=7, candles[])
    UI->>UI: computeCandleBounds(0.08) +<br/>applyCandleSeries() + candleChart.update()
    UI->>UI: wickPlugin clips H/L wicks<br/>syncUrlParams() updates URL
```

![Analytics AJAX Zoom Sequence Diagram](assets/diagrams/04b-seq-analytics-ajax.png)

> **Simple Explanation (Explain Like I'm 10):** Think of ordering a currency change at a restaurant without standing up from your table. When you tap **`1W`** (`1`), JavaScript sends a silent background runner (`2`) instead of reloading the whole screen. Django checks a **5-minute currency exchange-rate sticky note** (`4–5`, calling Coinbase only if expired), pulls the last `7` cleaned daily candles (`6–7`), reverses them into calendar order + multiplies USD prices into Rupees (`8`), and mails JSON back (`9`) so Chart.js updates just the candlestick chart and browser URL silently (`10–11`).

**Detailed Explanation (Step-by-Step):**
1. **Button Event & Async Fetch (Steps `1–3`):** Clicking `1W` (`data-days="7"`) inside `dashboard/lakehouse/templates/lakehouse/analytics.html:261-272` invokes `refreshCandlesCard(7)`, firing `GET /api/candles/?pair=BTC-USD&days=7&currency=INR` over **Arrow `Q`** without page reload. `views.candles_api` (`dashboard/lakehouse/views.py:376-390`) validates `pair` and clamps `days` (`1..365`) via `_parse_int_param`.
2. **Thread-Safe 300s FX Lookup & Silver Query (Steps `4–7`):** `currency.get_fx_rates()` (`dashboard/lakehouse/currency.py:115-144`) checks cached rates under `_FX_LOCK` (`_FX_TTL_SECONDS = 300`); on cache expiry, it performs `requests.get("/v2/exchange-rates?currency=USD")` **outside `_FX_LOCK`** (**Arrow `P`**, Steps `4–5`). Next, `repository.get_candle_rows()` (`dashboard/lakehouse/repository.py:138-154`) queries `analytics.stg_candles` (**Box `10`**) using parameterized `ORDER BY day DESC LIMIT %s` (Steps `6–7`).
3. **Transform, Return & Canvas Redraw (Steps `8–11`):** `services.get_historical_candles()` (`dashboard/lakehouse/services.py:145-161`) reverses rows chronologically and converts OHLC + volume via `(amt / from_rate) * to_rate` before returning JSON `200 OK` (`Steps 8–9`). Client JS computes `8%` wick headroom (`computeCandleBounds(0.08)`), calls `candleChart.update()`, clips high/low wicks via `wickPlugin` (`dashboard/lakehouse/templates/lakehouse/analytics.html:116-143`), and updates `?zoom=1W` via `history.replaceState()` (`Steps 10–11`).

**Files each participant maps to:**
- **`14. Browser UI`:** `dashboard/lakehouse/templates/lakehouse/analytics.html:103-143`, `dashboard/lakehouse/templates/lakehouse/analytics.html:213-272`
- **`13. Django`:** `dashboard/lakehouse/urls.py:17`, `dashboard/lakehouse/views.py:376-390`, `dashboard/lakehouse/services.py:145-161`, `dashboard/lakehouse/repository.py:138-154`
- **`2. Coinbase REST FX`:** `dashboard/lakehouse/currency.py:97-144`
- **`10. / 9. stg_candles & raw_candles`:** `dbt/models/staging/stg_candles.sql:1-23`

**Quick memory visual:** See the full 4-step AJAX Zoom & FX conversion graphic in [`whiteboard-ajax-hybrid.png`](assets/diagrams/whiteboard-ajax-hybrid.png) (`Click 1W -> GET /api/candles/ -> 300s FX cache / Coinbase FX -> stg_candles DESC LIMIT 7 -> Chart.js wickPlugin redraw`).

### Sequence 3: Daily Batch Backfill, Chained dbt & Failure Alerting (`04c-seq-batch-airflow-dbt`)

```mermaid
sequenceDiagram
    autonumber
    participant CB as 2. Coinbase REST Candles
    participant C1 as 6. Airflow: daily_candles
    participant ADB as 7. airflow-db
    participant C2 as 8. Airflow: dbt_transform
    participant PG as 9. Bronze / 10. Silver / 11. Gold
    participant QA as 12. dbt Quality Gates
    participant WH as 15. ALERT_WEBHOOK_URL

    C1->>CB: Arrow E: GET /candles?granularity=86400
    CB-->>C1: JSON [ts, low, high, open, close, vol]
    C1->>PG: Arrow F: execute_values INSERT raw_candles
    C1->>ADB: Arrow H: mark fetch_and_load success
    C1->>C2: Arrow G: TriggerDagRunOperator (dbt_transform)
    C2->>PG: Arrow J/K/L: dbt run --profiles-dir .
    C2->>QA: Arrow J/M: dbt test --profiles-dir .
    C2->>ADB: Arrow I: save task state & logs
    opt On any task failure
        C1-->>WH: Arrow R: POST notify_failure JSON
        C2-->>WH: Arrow S: POST notify_failure JSON
    end
```

![Batch Airflow dbt Sequence Diagram](assets/diagrams/04c-seq-batch-airflow-dbt.png)

> **Simple Explanation (Explain Like I'm 10):** This sequence tells the story of the **nightly robot shift** from step `1` to `10`. Once a day at midnight, Airflow's `daily_candles` robot downloads Coinbase's official 24-hour candles (`1–2`), loads them into Postgres (`3`), logs completion in `airflow-db` (`4`), and rings a handoff bell (`5`) telling `dbt_transform` to wake up (`6–8`) — clean the SQL tables (`dbt run`), run `13` safety tests (`dbt test`), and save its log. If anything breaks along the way (bottom orange box `9–10`), either robot sends an emergency alert message to `ALERT_WEBHOOK_URL` (`Box 15`).

**Detailed Explanation (Step-by-Step):**
1. **Scheduled Daily Candle Pull (Steps `1–4`):** `daily_candles` (`@daily`, unpaused via `is_paused_upon_creation=False`, `airflow/dags/daily_candles_dag.py:58-115`) requests `GET /products/{pair}/candles?granularity=86400` from Coinbase REST (**Arrow `E`**, Steps `1–2`), unpacks `[ts, low, high, open, close, vol]` tuples, and bulk-inserts rows into `public.raw_candles` using `psycopg2.extras.execute_values` (**Arrow `F`**, Step `3`), recording task state inside `airflow-db` (**Arrow `H`**, Step `4`).
2. **DAG Chaining & Warehouse ELT (Steps `5–8`):** Upstream task completion immediately triggers `dbt_transform` (`Box 8`) via `TriggerDagRunOperator` (**Arrow `G`**, Step `5`, `airflow/dags/dbt_run_dag.py:8-29`). The custom `airflow:2.9.0` + `dbt-postgres` container executes `dbt run --profiles-dir .` (`Arrows J/K/L`, Step `6`) followed by `dbt test --profiles-dir .` across all `13` schema assertions (`Arrows J/M`, Step `7`), recording logs in `airflow-db` (**Arrow `I`**, Step `8`).
3. **Failure Alerting (`OPT` Box, Steps `9–10`):** Both DAGs wire `on_failure_callback = notify_failure` (`airflow/dags/alerting.py:9-35`). When `ALERT_WEBHOOK_URL` is set and any task raises an error, Airflow posts sanitized JSON (exception type name only, zero secrets) to **Box `15`** over **Arrows `R` & `S`**.

**Files each participant maps to:**
- **`2. Coinbase REST`:** `airflow/dags/daily_candles_dag.py:60`
- **`6. daily_candles`:** `airflow/dags/daily_candles_dag.py:58-115`
- **`7. airflow-db`:** `docker-compose.yml:36-49`, `docker-compose.yml:65`
- **`8. dbt_transform`:** `airflow/dags/dbt_run_dag.py:8-29`
- **`9–12. Postgres / dbt`:** `dbt/models/staging/*.sql`, `dbt/models/marts/*.sql`, `dbt/models/schema.yml:1-46`
- **`15. Webhook`:** `airflow/dags/alerting.py:9-35`

**Quick memory path (daily batch + alert callback):**
- **Happy path:** `[2. REST Candles] -(E)-> [6. daily_candles] -(F)-> [9. raw_candles]` -> Arrow `G` (`TriggerDagRunOperator`) -> `[8. dbt_transform] -(J)-> [10–12. dbt run -> dbt test]` (states logged to `7. airflow-db`)
- **Failure path:** Any task failure in `[6]` or `[8]` invokes `on_failure_callback` -> Arrow `R`/`S` POST to `[15. Alert Webhook]`

---

## 3e. Data Flow Diagram (`05-data-flow`)

```mermaid
flowchart LR
    E1["1. Coinbase WS &<br/>2. REST /candles"] -->|Arrows A-D & E-F| BR["9. Bronze (public.*)<br/>raw_trades, raw_candles<br/>Append-only + indexes"]
    BR -->|Arrow K: ROW_NUMBER dedup| SV["10. Silver (analytics.* views)<br/>stg_trades, stg_candles<br/>Freshness thresholds"]
    SV -->|Arrow L: ref transforms| GD["11. Gold (analytics.* tables)<br/>dim_pair, fact_trades,<br/>agg_hourly_ohlc, agg_daily_volume,<br/>reconciliation (+ indexes)"]
    GD -->|Arrow M| GATES["12. 13 Schema Tests"]
    BR -->|Arrow N: live points| OUT["13. Django -> 14. UI &<br/>15. Prometheus /metrics/"]
    GD -->|Arrow O: marts & Admin| OUT
```

![Data Flow Diagram](assets/diagrams/05-data-flow.png)

> **Simple Explanation (Explain Like I'm 10):** Watch market data get cleaner from left to right like filtering river water into labeled drinking bottles. Coinbase pours raw facts (`Boxes 1–2`) into **Bronze (`9`)** without deleting anything. **Silver (`10`)** filters duplicates and zeros cleanly with zero extra disk copies. **Gold (`11`)** packs fast summary tables verified by `13` tests (`12`). Look at the **bottom path (`Boxes 13–15`)**: **Arrow `N`** is an express shortcut straight from Bronze for fresh sub-second live prices, while **Arrow `O`** serves polished Gold charts and Admin views.

**Detailed Explanation (Step-by-Step):**
1. **Bronze Landing (`Box 9` -> `Arrows A–F`):** Live WebSocket matches (`Arrows A–D`) and `@daily` REST candles (`Arrows E–F`) land append-only in `public.raw_trades` and `public.raw_candles` with composite `(product_id, time DESC)` indexes (`ingestion/consumer.py:18-37`, `airflow/dags/daily_candles_dag.py:25-44`). Unconstrained DDL avoids `UNIQUE` index lock stalls during ingest spikes.
2. **Silver Cleaning Views (`Box 10` -> `Arrow K`):** dbt materializes `analytics.stg_trades` (`ROW_NUMBER()` partition by `trade_id` ascending `ingested_at`, `price > 0 AND size > 0`) and `analytics.stg_candles` (descending `ingested_at`, `volume >= 0`) as zero-storage SQL views, paired with `sources.yml` freshness SLA thresholds (`24h/48h` warn, `168h` error).
3. **Gold Marts & Tests (`Boxes 11–12` -> `Arrows L–M`):** `dbt` builds `dim_pair`, `fact_trades`, `agg_hourly_ohlc`, `agg_daily_volume`, and `reconciliation` with `post_hook` DESC indexes, then enforces `13` `unique`, `not_null`, and `accepted_values` tests (`dbt/models/schema.yml:1-46`).
4. **Dual Serving Bypass (`Boxes 13–15` -> `Arrows N & O`):** Django queries Gold marts (`Arrow O`) plus Silver `stg_candles` for analytics/reconciliation/`/admin/`/`/metrics/`, while bypassing Gold/Silver to read `public.raw_trades` directly (`Arrow N`, `dashboard/lakehouse/repository.py:260-278`) whenever live ticks are `<= 120s` fresh.

**Files each box maps to:**
- **Bronze `Box 9`:** `ingestion/consumer.py:18-37`, `airflow/dags/daily_candles_dag.py:25-44`
- **Silver `Box 10`:** `dbt/models/staging/stg_trades.sql:1-23`, `dbt/models/staging/stg_candles.sql:1-23`, `dbt/models/staging/sources.yml:1-15`
- **Gold `Box 11`:** `dbt/models/marts/dim_pair.sql`, `dbt/models/marts/fact_trades.sql`, `dbt/models/marts/agg_hourly_ohlc.sql`, `dbt/models/marts/agg_daily_volume.sql`, `dbt/models/marts/reconciliation.sql`
- **Quality Gates `Box 12`:** `dbt/models/schema.yml:1-46`
- **Serving `Boxes 13–15`:** `dashboard/lakehouse/repository.py:81-339`, `dashboard/lakehouse/services.py:89-432`

**Medallion Layer Whiteboard Visual:**

![Medallion Data Flow Sheet](assets/diagrams/whiteboard-medallion.png)

> **Simple Explanation (Explain Like I'm 10):** Think of organizing school photos across three colored folders from left to right: **1. Bronze (left amber card)** keeps every raw unedited print safely—even duplicates; **2. Silver (middle blue card)** acts like a smart magnifying glass that hides duplicate prints and smudges without touching the originals; and **3. Gold (right green card)** publishes finished photo albums (`fact_trades`, `agg_hourly_ohlc`), daily totals, and an audit report card (`reconciliation`) verified by `13` automatic tests.

**Detailed Explanation (Step-by-Step):**
1. **Left Card — Bronze (`Box 9: public.*`):** Append-only `public.raw_trades` (from `consumer.py`, no `UNIQUE` locks, indexed `(product_id, event_time DESC)`) and `public.raw_candles` (from `daily_candles_dag.py` via `execute_values`, indexed `(product_id, candle_time DESC)`), also directly queried by **Arrow `N`** for `<= 120s` live stream points.
2. **Middle Card — Silver Views (`Box 10: analytics.*`, `Arrow K`):** Zero-disk `+materialized: view` SQL transforms: `stg_trades` (`ROW_NUMBER() PARTITION BY trade_id ORDER BY ingested_at ASC`, `price > 0 AND size > 0`) and `stg_candles` (`ORDER BY ingested_at DESC` latest candle wins, `volume >= 0` — queried directly by Django candle APIs), guarded by `sources.yml` SLA thresholds (`24h/48h` warn, `168h` error).
3. **Right Card — Gold + Quality Tests (`Boxes 11–12`, `Arrows L + M`):** Materialized tables `dim_pair`, `agg_daily_volume`, `fact_trades`, `agg_hourly_ohlc` (using `post_hook` composite DESC indexes + `array_agg(price ORDER BY event_time)[1]` open/close), and `reconciliation` (`official LEFT JOIN my_daily` with `NULLIF` guard emitting `NO_STREAM_DATA | DIVERGENT | OK`), validated by `13` `unique`, `not_null`, and `accepted_values` tests.

---

## 3f. Database Entity-Relationship (ER) Diagram (`06-database-er`)

```mermaid
erDiagram
    RAW_TRADES {
        bigint trade_id
        bigint sequence
        text product_id
        text side
        double size
        double price
        timestamptz event_time
        timestamptz ingested_at
    }
    RAW_CANDLES {
        text product_id
        timestamptz candle_time
        double low
        double high
        double open
        double close
        double volume
        timestamptz ingested_at
    }
    DIM_PAIR {
        text product_id PK
        text base_currency
        text quote_currency
    }
    FACT_TRADES {
        bigint trade_id PK
        text product_id
        text base_currency
        text quote_currency
        text side
        double size
        double price
        double notional_value
        timestamptz event_time
        date trade_date
    }
    AGG_HOURLY_OHLC {
        text product_id
        timestamptz hour
        double open
        double high
        double low
        double close
        double volume
        bigint trade_count
    }
    AGG_DAILY_VOLUME {
        text product_id
        text quote_currency
        date trade_date
        double total_volume
        double total_notional_value
        bigint trade_count
    }
    RECONCILIATION {
        text product_id
        date day
        double my_volume
        double official_volume
        double volume_gap
        text status
    }

    RAW_TRADES ||--o{ FACT_TRADES : "stg_trades dedup"
    RAW_TRADES ||--o{ AGG_HOURLY_OHLC : "date_trunc hour"
    RAW_TRADES ||--o{ AGG_DAILY_VOLUME : "sum by trade_date"
    DIM_PAIR ||--o{ FACT_TRADES : "pairs catalog"
    RAW_TRADES ||--o{ RECONCILIATION : "my_volume"
    RAW_CANDLES ||--o{ RECONCILIATION : "official_volume"
```

![Database ER Diagram](assets/diagrams/06-database-er.png)

> **Simple Explanation (Explain Like I'm 10):** This blueprint shows all `7` main database notebooks and every column stored inside them. **Along the top**, `RAW_TRADES` and `RAW_CANDLES` act as unlocked receiving logs storing raw arrivals, while `DIM_PAIR` is the master dictionary splitting coin names like `BTC-USD` into base (`BTC`) and quote (`USD`). **Along the bottom**, arrows show how dbt shapes those raw notes into `4` organized notebooks: hourly price bars (`AGG_HOURLY_OHLC`), daily totals (`AGG_DAILY_VOLUME`), deduplicated single trades (`FACT_TRADES`), and an honesty scorecard (`RECONCILIATION`).

**Detailed Explanation (Step-by-Step):**
1. **Top Receiving Layer (`RAW_TRADES`, `RAW_CANDLES`, `DIM_PAIR`):** `public.raw_trades` stores raw `trade_id`, `sequence`, `product_id`, `side`, `size`, `price`, `event_time`, `ingested_at` (`ingestion/consumer.py:18-31`); `public.raw_candles` stores official Coinbase snapshots (`airflow/dags/daily_candles_dag.py:25-38`). `analytics.dim_pair` (`dbt/models/marts/dim_pair.sql:1-10`) unions distinct pairs across both feeds and enforces `product_id` `PK` semantics via `dbt` tests.
2. **Gold Fact & Rollup Marts (`FACT_TRADES`, `AGG_HOURLY_OHLC`, `AGG_DAILY_VOLUME`):** Via `stg_trades` deduplication, `FACT_TRADES` (`trade_id` PK) enriches trades with `base_currency`, `quote_currency`, and `notional_value`; `AGG_HOURLY_OHLC` (`dbt/models/marts/agg_hourly_ohlc.sql:1-21`) truncates timestamps to hour buckets and uses ordered `array_agg(price ORDER BY event_time)[1]` for exact open/close; `AGG_DAILY_VOLUME` aggregates daily volumes and trade counts.
3. **Volume Integrity Mart (`RECONCILIATION`):** Left-joins official daily volume from `stg_candles` against streamed `AGG_DAILY_VOLUME` (`dbt/models/marts/reconciliation.sql:1-35`), computing `volume_gap` and emitting `status` (`NO_STREAM_DATA`, `DIVERGENT`, or `OK`). Note: foreign keys are validated logically by the `13` tests in `dbt/models/schema.yml:1-46` rather than Postgres FK locks.

**Files each entity maps to:**
- `RAW_TRADES`: `ingestion/consumer.py:18-31`
- `RAW_CANDLES`: `airflow/dags/daily_candles_dag.py:25-38`
- `DIM_PAIR`: `dbt/models/marts/dim_pair.sql:1-10`, `dashboard/lakehouse/models.py:4-21`
- `FACT_TRADES`: `dbt/models/marts/fact_trades.sql:1-21`, `dashboard/lakehouse/models.py:24-50`
- `AGG_HOURLY_OHLC`: `dbt/models/marts/agg_hourly_ohlc.sql:1-21`
- `AGG_DAILY_VOLUME`: `dbt/models/marts/agg_daily_volume.sql:1-10`
- `RECONCILIATION`: `dbt/models/marts/reconciliation.sql:1-35`

**Quick memory lineage:**
- `RAW_TRADES` -> `stg_trades` (`ROW_NUMBER` ASC) feeds `FACT_TRADES`, `AGG_HOURLY_OHLC`, `AGG_DAILY_VOLUME` (`my_daily`), and the stream side of `RECONCILIATION`.
- `RAW_CANDLES` -> `stg_candles` (`ROW_NUMBER` DESC) feeds Django chart candles directly AND the official side of `RECONCILIATION` (`LEFT JOIN` against `AGG_DAILY_VOLUME`), while `DIM_PAIR` unions distinct pairs across both sources.

---

## 3g. UI Component Tree (`07-ui-component-tree`)

```mermaid
flowchart TB
    BASE["base.html (Box 14 Shell)<br/>Navbar + GET Filter Form<br/>(pair, quote, currency) + LIVE badge"]
    BASE --> OV["overview.html (/)<br/>Live Ticker (3s fetch)<br/>ovHeroChart + Sparklines + QA Snapshot"]
    BASE --> LV["live.html (/live/)<br/>liveStreamChart (2s/5s/10s AbortController)<br/>Source Toggle + Recent Trades"]
    BASE --> AN["analytics.html (/analytics/)<br/>candleChart + wickPlugin (1W/1M/1Y/ALL/Hourly)<br/>perfChart (7D/30D/90D) + ingestCompareChart"]
    BASE --> PL["pipeline.html (/pipeline/)<br/>4 KPI Cards + Reconciliation Table<br/>API Links + /metrics/ PROM + Admin"]
    URL["Browser URL Query State<br/>params: pair, quote, currency, zoom, perf_days"] -.->|Read & replaceState| BASE
```

![UI Component Tree](assets/diagrams/07-ui-component-tree.png)

> **Simple Explanation (Explain Like I'm 10):** Picture the **top orange URL bar box** as your web browser's address memory keeping track of which coin (`BTC-USD`), quote filter, and currency (`USD`/`INR`) you selected. Right underneath sits **`base.html`** — the shared picture frame holding the navigation bar, filters, and green `LIVE` badge across every screen. Branching across the bottom are the **4 web pages** plugged inside that frame (`Overview`, `Live Stream`, `Analytics & OHLC`, and `Pipeline & QA`), each updating its own charts smoothly via JavaScript.

**Detailed Explanation (Step-by-Step):**
1. **URL State Synchronization (`dashboard/lakehouse/templates/lakehouse/base.html:285-351`, `dashboard/lakehouse/views.py:74-108`):** Global filters (`pair`, `quote`, `currency`) and chart view state (`zoom`, `perf_days`) live in URL query parameters synced via GET form submission and `history.replaceState()`, preserving context cleanly across tab switches.
2. **Shared Shell (`base.html`):** `_base_context` builds navbar selectors and pair metadata gracefully even during database outages (`dashboard/lakehouse/templates/lakehouse/base.html:340-345` alert banner), ensuring navigation remains responsive (`HTTP 200`).
3. **Four Specialized Tab Templates (`Box 14`):**
   - `overview.html` (`/`): 3-second live hero ticker via `AbortController` + `/api/live/`, `ovHeroChart` multi-pair comparison curve, `14d` mini table sparklines, and QA status snapshot.
   - `live.html` (`/live/`): Selectable `2s/5s/10s` polling chart, `Auto` vs `Coinbase Spot` source toggle, pause button, and recent raw trade table.
   - `analytics.html` (`/analytics/`): Historical candlestick + volume chart with custom `wickPlugin` high-low rendering (`1W/1M/1Y/ALL/Hourly` AJAX zoom via `/api/candles/` & `/api/ohlc/`), normalized `perfChart`, and `ingestCompareChart`.
   - `pipeline.html` (`/pipeline/`): `4` warehouse KPI count cards, reconciliation audit table, clickable JSON API links, Prometheus `/metrics/`, and Read-Only `/admin/` links (`DimPairAdmin` & `FactTradeAdmin`).

**Files each box maps to:**
- **Browser URL State & Shell `base.html`:** `dashboard/lakehouse/templates/lakehouse/base.html:285-351`, `dashboard/lakehouse/views.py:74-108`
- **`overview.html`:** `dashboard/lakehouse/templates/lakehouse/overview.html:6-236`
- **`live.html`:** `dashboard/lakehouse/templates/lakehouse/live.html:6-222`
- **`analytics.html`:** `dashboard/lakehouse/templates/lakehouse/analytics.html:6-365`
- **`pipeline.html`:** `dashboard/lakehouse/templates/lakehouse/pipeline.html:6-95`

**Quick memory template hierarchy:**
- **URL Query Params** (`?pair`, `quote`, `currency`, `zoom`) hydrate `[base.html]` (Topbar + Global Filter Form):
  - `overview.html`: 3s live ticker poll + multi-pair hero chart + sparklines
  - `live.html`: `2s/5s/10s` `AbortController` poll + source toggle + recent trade table
  - `analytics.html`: Candles + `wickPlugin` AJAX zoom + 30D performance + ingestion ratio bars
  - `pipeline.html`: 4 KPI cards + reconciliation status table + API/`/metrics/`/Admin links

---

## 3h. State Diagram (`08-state-transitions`)

```mermaid
stateDiagram-v2
    state "Reconciliation Day Status (Box 11)" as RECON {
        [*] --> NO_STREAM_DATA: official_volume only (my_volume is NULL)
        NO_STREAM_DATA --> DIVERGENT: Live trades arrive + dbt run (gap > 50%)
        DIVERGENT --> OK: Full-day continuous stream (gap <= 50%)
    }
    state "Live Tick Source Mode (Box 13)" as LIVE {
        [*] --> postgres_stream: raw_trades age <= 120s
        postgres_stream --> coinbase_ticker: stream stale (> 120s) or source=coinbase
        coinbase_ticker --> postgres_cached: Coinbase REST unreachable + old DB rows exist
        coinbase_ticker --> unavailable: Coinbase unreachable + 0 DB rows
    }
```

![State Transitions Diagram](assets/diagrams/08-state-transitions.png)

> **Simple Explanation (Explain Like I'm 10):** Look at two separate traffic-light ladders side by side. **On the left (`Box 11 Reconciliation`)**, each day's audit badge starts blank/gray (`NO_STREAM_DATA`) when only Coinbase's summary exists, turns orange (`DIVERGENT`) if our live stream missed over half of the day's trades, and turns green (`OK`) once our live stream aligns within `50%`. **On the right (`Box 13 Live Stream`)**, our UI climbs down a graceful backup ladder: prefer local `postgres_stream` (`<= 120s` fresh), switch to `coinbase_ticker` if our worker stopped, fall back to `postgres_cached` if Wi-Fi fails, or show `unavailable` without crashing.

**Detailed Explanation (Step-by-Step):**
1. **Reconciliation Audit State Machine (Left Panel — `dbt/models/marts/reconciliation.sql:26-31`, `dashboard/lakehouse/services.py:131-142`):**
   - Initial state `NO_STREAM_DATA`: When `my_volume IS NULL` (historical days before stream capture began), daily official candles render normally without flagging a false failure.
   - Transition to `DIVERGENT`: Once streamed trades land and `dbt run` executes, any day where `volume_gap` exceeds `50%` relative to `official_volume` marks `DIVERGENT`.
   - Transition to `OK`: Days with continuous 24-hour UTC streaming capture within `<= 50%` divergence automatically qualify as `OK`.
2. **Hybrid Live Source State Machine (Right Panel — `dashboard/lakehouse/services.py:280-395`, `dashboard/lakehouse/views.py:111-121`):**
   - Initial `postgres_stream`: Selected when `source=auto` and newest `public.raw_trades` row age is `<= 120` seconds.
   - Failover to `coinbase_ticker`: Triggered when DB stream age exceeds `120s` or explicit `source=coinbase` is chosen, fetching `Arrow P` (`/products/{pair}/ticker`).
   - Degraded Fallback (`postgres_cached` -> `unavailable`): If external Coinbase HTTP raises an error/timeout, `_resolve_latest_tick` returns older saved DB ticks (`postgres_cached`) or `unavailable` with clean UI status rather than `HTTP 500`.

**Files each state machine maps to:**
- **Reconciliation Statuses:** `dbt/models/marts/reconciliation.sql:26-31`, `dashboard/lakehouse/services.py:131-142`
- **Live Source Modes:** `dashboard/lakehouse/services.py:280-395`, `dashboard/lakehouse/views.py:111-121`

**Quick memory state transitions:**
- **Reconciliation (`Box 11`):** `NO_STREAM_DATA` -> `(stream + dbt, >50% gap)` -> `DIVERGENT` -> `(full UTC capture <=50% gap)` -> `OK`
- **Live Tick Mode (`Box 13`):** `postgres_stream` (`<=120s`) -> `(stale)` -> `coinbase_ticker` -> `(REST offline + cached DB rows)` -> `postgres_cached` (or `unavailable` if `0` rows)

---

## 3i. Deployment & Infrastructure Diagram (`09-deployment-infra`)

```mermaid
flowchart TB
    subgraph HOST["Host OS (.env + Host Services)"]
        direction LR
        HP1["3. producer.py (.venv)<br/>WS_MODE, CRYPTO_PAIRS"]
        HP2["5. consumer.py (.venv)<br/>CONSUMER_BATCH_SIZE"]
        HPG["9. Host PostgreSQL 18<br/>:5432 (warehouse db)"]
    end

    subgraph DOCKER["Docker Compose Network"]
        DKF["4. kafka container<br/>apache/kafka:3.8.0 :9092"]
        DADB["7. airflow-db container<br/>postgres:16"]
        DAIR["6 & 8. airflow container<br/>custom :2.9.0 + dbt :8080<br/>mounts ./airflow/dags & ./dbt"]
        DWEB["13. dashboard container<br/>profile: web (:8000)<br/>Gunicorn + WhiteNoise"]
        DPG["Optional warehouse container<br/>profile: docker-postgres (:5432)"]
    end

    HP1 -->|localhost:9092| DKF
    DKF -->|localhost:9092| HP2
    HP2 -->|localhost:5432| HPG
    DAIR --> DADB
    DAIR -->|host.docker.internal:5432| HPG
    DWEB -->|host.docker.internal:5432| HPG
    DPG -.->|replaces Host PG if no local 5432| DWEB
```

![Deployment and Infrastructure Diagram](assets/diagrams/09-deployment-infra.png)

> **Simple Explanation (Explain Like I'm 10):** Look at the **two neighborhoods side by side**: **Left (green Host OS)** holds Python workers (`producer.py`, `consumer.py`) and your main PostgreSQL database running right on your computer. **Right (amber Docker Compose)** holds containerized services (`kafka` broker, `airflow` + `airflow-db`, and optional `dashboard` web server + fallback `warehouse` box). The arrows across the middle explain the addresses they use to talk: programs on your laptop dial **`localhost`**, while containers inside Docker cross a special network bridge called **`host.docker.internal:5432`** to reach your computer's database.

**Detailed Explanation (Step-by-Step):**
1. **Host OS Boundary (Left — `.env.example:1-15`, `ingestion/settings.py:6-33`):** `producer.py` (`Box 3`) and `consumer.py` (`Box 5`) run inside the host `.venv` Python runtime, connecting to Kafka on `localhost:9092` and PostgreSQL `18` (`Box 9`, `warehouse` DB) on `localhost:5432`.
2. **Docker Compose Network (Right — `docker-compose.yml:1-109`):** Always-on services include `kafka` (`apache/kafka:3.8.0` KRaft mode `:9092`, zero ZooKeeper, `Box 4`), `airflow-db` (`postgres:16` with named volume `airflow_db_data`, `Box 7`), and custom `airflow` (`:8080`, binding `./airflow/dags` and `./dbt`, `Boxes 6 & 8`).
3. **Optional Compose Profiles & Cross-Boundary Bridge:** `--profile web` starts containerized Gunicorn + WhiteNoise `dashboard` (`Box 13`, `:8000`); `--profile docker-postgres` launches a containerized `warehouse` DB (`warehouse_data` volume) for fresh machines without local PostgreSQL. Both `airflow` and `dashboard` containers connect to host Postgres via `host.docker.internal:5432`.

**Files each box maps to:**
- **Host `.env` & Workers (`3`, `5`):** `.env.example:1-15`, `ingestion/settings.py:6-33`, `ingestion/db.py:10-18`
- **`kafka` (`4`):** `docker-compose.yml:2-16`
- **`warehouse` optional (`9`):** `docker-compose.yml:18-34` (`profiles: ["docker-postgres"]`)
- **`airflow-db` (`7`) & `airflow` (`6`, `8`):** `docker-compose.yml:36-83`, `airflow/Dockerfile:1-3`
- **`dashboard` (`13`):** `docker-compose.yml:85-105` (`profiles: ["web"]`), `dashboard/Dockerfile:1-18`

**Quick memory boundary (`Host .venv` vs `Docker Compose`):**
- **Host OS (`.env` + `.venv`):** `ingestion/producer.py` (`3`) & `ingestion/consumer.py` (`5`) talk to Kafka (`4`) on `localhost:9092` and Postgres (`9`) on `localhost:5432`.
- **Docker Compose Network:** `airflow` (`6`/`8`, `:8080`) connects to `airflow-db` (`7`), while `airflow` and containerized `dashboard` (`13`, `:8000`, `web` profile) reach host Postgres via `host.docker.internal:5432`.

---

## 3j. Build, Test & CI/CD Pipeline Diagram (`10-ci-cd-pipeline`)

```mermaid
flowchart LR
    PUSH["Push / PR to main<br/>.github/workflows/ci.yml"] --> PY["setup-python 3.12<br/>pip install -r requirements.txt"]
    PY --> RUFF["Lint: ruff check<br/>uses pyproject.toml"]
    RUFF --> ING["Ingestion Tests<br/>unittest (6 mock tests)"]
    ING --> DJ["Django Tests (SQLite override)<br/>manage.py test lakehouse (10 tests)"]
    DJ --> BUILD["Docker Image Builds<br/>airflow/Dockerfile & dashboard/Dockerfile"]
    BUILD --> DBT["Runtime Gate (Box 12)<br/>dbt test --profiles-dir . (13 assertions)"]
```

![CI/CD Pipeline Diagram](assets/diagrams/10-ci-cd-pipeline.png)

> **Simple Explanation (Explain Like I'm 10):** Follow the `6` checkpoints from top-left to bottom-right like a safety obstacle course before code changes go live. **Steps `1–3`** happen automatically on GitHub: spin up Python `3.12`, install dependencies, and run `ruff` to check code style. **Steps `4–5`** run `6` ingestion tests and `10` Django website tests against an instant mock SQLite database so feedback takes seconds. Finally, **Step `6` (`Box 12`)** builds the Airflow and Django Docker containers and runs `13` `dbt test` quality checks against the real PostgreSQL warehouse.

**Detailed Explanation (Step-by-Step):**
1. **GitHub Trigger & Runtime Setup (Steps `1–2` — `.github/workflows/ci.yml:1-26`):** Any `push` or `pull_request` on `main` launches `ubuntu-latest` with Python `3.12` and installs pinned versions from `requirements.txt:1-10`.
2. **Static Style & Automated Mocked Suites (Steps `3–5`):** `ruff check` enforces code cleanliness and `isort` import rules defined in `pyproject.toml:1-3`. Next, `python -m unittest ingestion.tests` (`1-100`) verifies pair parsing, `SequenceTracker`, `parse_trade_record`, and webhook payload formatting (`6` tests), followed by `DJANGO_DB_ENGINE=sqlite python dashboard/manage.py test lakehouse` (`10` view/API/FX/`/metrics/`/`503` tests in `dashboard/lakehouse/tests.py:1-422`).
3. **Container Build & Runtime Warehouse Gate (Step `6`, `Box 12`):** Docker images compile `airflow/Dockerfile:1-3` (`airflow:2.9.0` + `dbt-postgres`) and `dashboard/Dockerfile:1-18` (running `collectstatic` for WhiteNoise), while live warehouse integrity is verified via `dbt test --profiles-dir .` (`13` assertions in `dbt/models/schema.yml:1-46`).

**Files each step maps to:**
- **GitHub Actions Workflow:** `.github/workflows/ci.yml:1-26`
- **Dependencies & Ruff Config:** `requirements.txt:1-10`, `pyproject.toml:1-3`
- **Ingestion Suite:** `ingestion/tests.py:1-100`
- **Django Test Suite & SQLite Switch:** `dashboard/config/settings.py:65-71`, `dashboard/lakehouse/tests.py:1-422`
- **Image Builds & dbt Gates:** `airflow/Dockerfile:1-3`, `dashboard/Dockerfile:1-18`, `dbt/models/schema.yml:1-46`

**Quick memory CI gates (`3` stages):**
1. **GitHub Actions (`.github/workflows/ci.yml`):** `ruff check` -> `6` mocked ingestion/alerting `unittest` cases -> `10` mocked Django SQLite tests (`DJANGO_DB_ENGINE=sqlite`).
2. **Docker Image Builds:** `airflow/Dockerfile` (+`dbt-postgres`) and `dashboard/Dockerfile` (+`collectstatic`).
3. **Runtime Warehouse Gate:** `dbt test --profiles-dir .` (`13` schema assertions against live `analytics.*`).

---

## 3k. Our Approach vs. Better Alternatives (Top 3 Design Decisions)

### Decision 1: dbt SQL Ownership + Unmanaged Django Models vs. Pure Django ORM (`11a-alt-orm-vs-dbt-sql`)

```mermaid
flowchart TB
    subgraph OUR["Our Approach (Boxes 10, 11, 13)"]
        O1["dbt owns SQL DDL<br/>fact_trades + post_hook indexes"]
        O2["Django managed=False Models<br/>+ Parameterized SQL in repository.py"]
        O1 --> O2
    end
    subgraph ALT["Alternative: Pure Django ORM"]
        A1["Django migrations own tables"]
        A2["ORM .annotate() / .values() SQL"]
        A1 --> A2
    end
```

![Decision 1 ORM vs dbt SQL](assets/diagrams/11a-alt-orm-vs-dbt-sql.png)

> **Simple Explanation (Explain Like I'm 10):** Compare the **left green card (what we chose)** against the **right amber card (alternative)**. On the **left**, **dbt** builds and indexes all analytical database tables (`analytics.*`), while **Django** puts a *'Look, Do Not Touch'* badge (`managed = False`) on them and runs clean raw SQL (`repository.py`). On the **right**, letting Django auto-migrations own analytics tables easily clashes whenever dbt rebuilds views and tables.

**Detailed Explanation (Step-by-Step):**
1. **Our Approach (`Left Green Card` — Boxes `10, 11, 13`):** `dbt` exclusively manages DDL (`CREATE VIEW` / `CREATE TABLE`), `ROW_NUMBER()` deduplication, and `post_hook` index creation (`dbt/models/marts/fact_trades.sql:1-21`). Django declares `DimPair` and `FactTrade` with `managed = False` (`dashboard/lakehouse/models.py:4-50`) for safe Read-Only `/admin/` (`dashboard/lakehouse/admin.py:6-46`), while analytics queries run explicit parameterized SQL (`%s`) inside `dashboard/lakehouse/repository.py:19-339` guarded by `ALLOWED_COUNT_TABLES`.
2. **Alternative (`Right Amber Card` — Pure Django ORM):** Letting `manage.py makemigrations` / `migrate` manage analytics DDL creates migration conflicts when `dbt run` replaces marts, and makes window deduplication, `DISTINCT ON`, and `array_agg` OHLC aggregations harder to express and tune than direct SQL.
3. **Bottom Trade-Off Takeaway:** Isolating schema ownership inside dbt prevents migration collisions while keeping Django's read paths fast and SQL-injection safe.

**Files mapped to:** `dbt/models/marts/fact_trades.sql:1-21`, `dashboard/lakehouse/models.py:4-50`, `dashboard/lakehouse/repository.py:19-339`, `dashboard/lakehouse/admin.py:6-46`

**Tradeoff summary:**
- **Built:** dbt owns `analytics.*` DDL & `post_hook` indexes; Django uses `managed = False` + parameterized SQL.
- **Alternative:** Django migrations own warehouse tables + ORM queries (harder window dedup SQL & clean table rebuilds).

### Decision 2: At-Least-Once Kafka + Downstream dbt Dedup vs. Streaming Stateful Exactly-Once (`11b-alt-kafka-tx-vs-dbt-dedup`)

```mermaid
flowchart TB
    subgraph OUR["Our Approach (Boxes 3, 4, 5, 10)"]
        O1["producer.py (acks=all, retries=5)<br/>-> Kafka -> consumer.py batch INSERT"]
        O2["Silver stg_trades View<br/>ROW_NUMBER() OVER (PARTITION BY trade_id)"]
        O1 --> O2
    end
    subgraph ALT["Alternative: Streaming Stateful Exactly-Once"]
        A1["Flink / Kafka Streams<br/>+ 2-Phase Commit DB Upserts"]
        A2["Deduplicated before Bronze landing"]
        A1 --> A2
    end
```

![Decision 2 Kafka Delivery vs dbt Dedup](assets/diagrams/11b-alt-kafka-tx-vs-dbt-dedup.png)

> **Simple Explanation (Explain Like I'm 10):** Look at the **left green path** versus the **right amber path**. **On the left (our build)**, fast truck drivers (`consumer.py`) unload trade batches straight onto the Bronze loading dock without pausing to check if a duplicate arrived, trusting Silver SQL (`ROW_NUMBER`) to clean duplicates later. **On the right (alternative)**, heavy tools like Flink check every trade ID with two-phase commits before saving — needed for instant bank fraud alerts, yet slower and harder to maintain on one laptop.

**Detailed Explanation (Step-by-Step):**
1. **Our Approach (`Left Green Card` — Boxes `3, 4, 5, 10`):** `ingestion/producer.py:58-66` enforces broker durability (`acks=all`, `retries=5`), `ingestion/consumer.py:18-37` executes fast append-only SQL `INSERT` batches (`CONSUMER_BATCH_SIZE`) into unconstrained `public.raw_trades`, and `dbt` Silver (`dbt/models/staging/stg_trades.sql:4-21`) resolves any at-least-once replays deterministically via `ROW_NUMBER() OVER (PARTITION BY trade_id ORDER BY ingested_at ASC) WHERE rn = 1`.
2. **Alternative (`Right Amber Card` — Flink / 2PC Upserts):** Stateful JVM stream engines or row-by-row `ON CONFLICT DO NOTHING` upserts prevent duplicates before disk landing, at the cost of distributed checkpoint state management and reduced insert throughput under burst market ticks.
3. **Bottom Trade-Off Takeaway:** Pairing fast append-only ingest with downstream SQL window deduplication guarantees exact analytics (`CORRECTIONS.md:132`) with minimal operational overhead.

**Files mapped to:** `ingestion/producer.py:58-66`, `ingestion/consumer.py:18-37`, `dbt/models/staging/stg_trades.sql:4-21`, `CORRECTIONS.md:132`

**Tradeoff summary:**
- **Built:** Kafka at-least-once batch `INSERT` into append-only Bronze -> dbt `ROW_NUMBER()` dedup in `stg_trades`.
- **Alternative:** Flink / Kafka Streams with two-phase commit upserts (higher operational complexity & lower ingest throughput).

### Decision 3: Local Compose + PostgreSQL vs. Cloud Managed Lakehouse (`11c-alt-postgres-vs-cloud-lakehouse`)

```mermaid
flowchart TB
    subgraph OUR["Our Approach (Boxes 4, 9, 11, 13)"]
        O1["Single Docker Host Compose<br/>Kafka 1-broker + Postgres 16/18 + Airflow"]
        O2["Zero cloud cost, runs identically locally"]
        O1 --> O2
    end
    subgraph ALT["Cloud OLAP Scale Alternative"]
        A1["Managed MSK / Confluent Kafka<br/>+ WS_MODE=per_pair shards"]
        A2["Snowflake / BigQuery + RDS + Grafana"]
        A1 --> A2
    end
```

![Decision 3 Local Compose vs Cloud Scale](assets/diagrams/11c-alt-postgres-vs-cloud-lakehouse.png)

> **Simple Explanation (Explain Like I'm 10):** Compare our **left green card** against the **right amber upgrade card**: the **left** lets anyone run the entire lakehouse free on one laptop using Docker Compose, 1-broker KRaft Kafka, and PostgreSQL (avoiding file locks with zero cloud bill). The **right** shows how every layer swaps cleanly later when scaling to billions of rows: Managed Kafka (MSK), `per_pair` sharded workers, Snowflake or BigQuery via dbt adapter swap, and Grafana.

**Detailed Explanation (Step-by-Step):**
1. **Our Approach (`Left Green Card` — Boxes `4, 9, 11, 13`):** Combines single-node KRaft Kafka (`apache/kafka:3.8.0`, zero ZooKeeper), PostgreSQL (`16/18`), Docker Compose (`docker-compose.yml:1-109`), and Django into a reproducible zero-cost local stack. PostgreSQL provides true client-server concurrency so `consumer.py`, Airflow/`dbt`, and Django never hit single-writer file locks like DuckDB or SQLite (`README.md:139`).
2. **Production Upgrade Path (`Right Amber Card` — `README.md:140, 155-156`):** Horizontally scale ingest threads via existing `WS_MODE=per_pair` (`ingestion/settings.py:28-32`), swap single-broker Kafka for Managed MSK / Confluent Cloud (`confluent-kafka`), swap `dbt-postgres` for `dbt-snowflake` or BigQuery at multi-billion-row OLAP scale, and wire Grafana to `/metrics/` + Slack/PagerDuty to `ALERT_WEBHOOK_URL`.
3. **Bottom Trade-Off Takeaway:** Clean modular boundaries keep local onboarding zero-cost while preserving a direct cloud scale migration path.

**Files mapped to:** `docker-compose.yml:1-109`, `ingestion/settings.py:28-32`, `README.md:136-156`

**Tradeoff summary:**
- **Built:** Single-host Docker Compose + 1-broker KRaft Kafka + PostgreSQL (zero cloud cost, reproducible locally).
- **Scale path:** Managed MSK + `WS_MODE=per_pair` workers + Snowflake/BigQuery/RDS + Grafana (`README` production roadmap).
