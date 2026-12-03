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

**What this diagram is showing (explain like I'm 10):**
Think of the big green center card (`Boxes 3–13`) as a busy pizza kitchen, and the boxes on the left and right as everyone standing *outside* the counter. On the **left**, Coinbase delivers fresh ingredients every second (`1. WebSocket`) and daily price books (`2. REST`), while the developer turns on the stove (`CLI & Compose`) and a kitchen safety robot runs checks whenever recipes change (`GitHub CI`). On the **right**, hungry visitors look at the menu charts (`14. Browser UI`), an alarm bell rings if a stove breaks (`15. Alert Receiver`), and a health meter counts completed dishes (`15. Prometheus`).

**How the pieces connect (`Boxes & Arrows`):**
Inbound feeds enter via **Arrows `A`, `E`, `P`** (`Boxes 1–2`), browser pages and JSON APIs travel both ways across **Arrow `Q`** (`Box 14`), failure webhooks fire across **Arrows `R`/`S`**, and `/metrics/` polls occur over **Arrow `T`** (`Box 15`).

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

**What this diagram is showing (explain like I'm 10):**
This is the full five-zone blueprint of the whole project from market feed to screen. At the **top**, Coinbase sends two feeds (`1` live ticker stream and `2` daily/FX prices). On the **left side (green Streaming track)**, `producer.py` (`3`) drops every live trade onto Kafka's shock-absorbing conveyor belt (`4`) so `consumer.py` (`5`) can load them calmly into PostgreSQL (`9`). On the **right side (Airflow Batch track)**, an alarm clock runs `daily_candles` (`6`) once a day, records progress in `airflow-db` (`7`), and nudges `dbt_transform` (`8`) to wash away duplicates (`10`), build fast summary tables (`11`), and check `13` data rules (`12`). At the **bottom**, Django (`13`) puts live ticks (`Arrow N`), clean history (`Arrow O`), or Coinbase spot backups (`Arrow P`) onto charts (`14`) while reporting errors and metrics (`15`).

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

> **What the 6-box map is saying (simple story):** Instead of memorizing all `15` tiny pieces separately, group them into `6` big Lego blocks you can sketch in 60 seconds: **Coinbase outside feeds (`1–2`)** -> **Fast streaming conveyor (`3–5`)** + **Nightly batch scheduler (`6–8`)** -> **Warehouse vault & quality guards (`9–12`)** -> **Website charts (`13–14`)** + **Alarms & health gauges (`15`)**.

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

**What this diagram is showing (explain like I'm 10):**
Think of the left green card (`Crypto Lakehouse/`) as the main hallway of an office building holding shared house rules (`docker-compose.yml`, `requirements.txt`, `.env.example`), and each of the six cards on the right as one specialized department door: `ingestion/` runs the live radio listeners (`Boxes 3, 5`), `airflow/` runs the daily alarm clock (`Boxes 6, 8, 15`), `dbt/` runs the SQL cleaning kitchen (`Boxes 10–12`), `dashboard/` runs the public TV screens (`Boxes 13–14`), `.github/workflows/` runs the automatic test inspector, and `docs/` + `interview-guide/` holds the instruction manuals.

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

**What this diagram is showing (explain like I'm 10):**
Read this left-to-right like a comic strip from step `1` down to step `11` showing how the **Live Stream** screen never freezes. **Steps `1–5`** show trades racing from Coinbase through Kafka into Postgres Bronze (`raw_trades`) all day long. **Steps `6–7`** happen every few seconds when your browser asks Django *"What is the newest Bitcoin price?"* Look at the two shaded decision boxes at the bottom: if a fresh trade arrived in Postgres within the last **2 minutes (`<= 120s`, green box `8`)**, Django hands back that real streamed data (`postgres_stream`). If our stream worker is paused (**orange box `9–11`**), Django calls Coinbase's public ticker backup (`Arrow P`) so your chart still moves smoothly.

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

**What this diagram is showing (explain like I'm 10):**
Follow steps `1` through `11` from top to bottom to see why clicking **`1W`** swaps your chart almost instantly without flashing a white screen. When you click `1W` (`1`), JavaScript sends a tiny background note (`2`) instead of reloading the whole site. Django cleans your inputs (`3`), checks a **5-minute currency exchange-rate sticky note** (`4–5`, fetching fresh rates over **Arrow `P`** only if stale), picks the last 7 daily candles from Postgres (`6–7`), flips and converts USD prices into Rupees (`8`), and mails the JSON back (`9`) so Chart.js redraws just the candlesticks and updates the browser URL silently (`10–11`).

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

**What this diagram is showing (explain like I'm 10):**
This sequence tells the story of the **nightly automatic robot shift** from step `1` to `10`. Once a day at midnight, Airflow's `daily_candles` robot downloads Coinbase's official 24-hour candles (`1–2`), saves them into Postgres (`3`), checks off its chore list in `airflow-db` (`4`), and rings a handoff bell (`5`, `TriggerDagRunOperator`) telling `dbt_transform` to start (`6–8`) — cleaning tables (`dbt run`), running `13` data tests (`dbt test`), and logging done. If anything breaks along the way (bottom orange box `9–10`), either robot sends an emergency JSON alert webhook to `ALERT_WEBHOOK_URL` (**Box `15`**).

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

**What this diagram is showing (explain like I'm 10):**
Watch raw market data grow cleaner from left to right like turning muddy river water into bottled drinking water. Coinbase drops raw facts (`Boxes 1–2`) into **Bronze (`9`)** untouched. Next, **Silver (`10`)** filters out duplicate messages and invalid zeros without making extra disk copies. Then **Gold (`11`)** packs fast summary tables checked by `13` automated tests (**`12`**). Notice the two lower paths into **Serving (`13–15`)**: **Arrow `N`** takes an express shortcut straight from Bronze when you want fresh sub-second ticks, while **Arrow `O`** carries clean Gold history tables to charts and `/admin/`.

**Files each box maps to:**
- **Bronze `Box 9`:** `ingestion/consumer.py:18-37`, `airflow/dags/daily_candles_dag.py:25-44`
- **Silver `Box 10`:** `dbt/models/staging/stg_trades.sql:1-23`, `dbt/models/staging/stg_candles.sql:1-23`, `dbt/models/staging/sources.yml:1-15`
- **Gold `Box 11`:** `dbt/models/marts/dim_pair.sql`, `dbt/models/marts/fact_trades.sql`, `dbt/models/marts/agg_hourly_ohlc.sql`, `dbt/models/marts/agg_daily_volume.sql`, `dbt/models/marts/reconciliation.sql`
- **Quality Gates `Box 12`:** `dbt/models/schema.yml:1-46`
- **Serving `Boxes 13–15`:** `dashboard/lakehouse/repository.py:81-339`, `dashboard/lakehouse/services.py:89-432`

**Medallion Layer Whiteboard Visual:**

![Medallion Data Flow Sheet](assets/diagrams/whiteboard-medallion.png)

> **What the Medallion card visual is saying (simple story):** Each vertical card shows what sits inside each folder: **Left (Bronze)** stores untouched raw deliveries + fast timestamps; **Middle (Silver)** picks one winner per ID (`ROW_NUMBER`) and filters bad values; **Right (Gold)** organizes clean lookup tables (`dim_pair`), hourly/daily totals, and an audit table (`reconciliation`) guarded by `13` quality checks.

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

**What this diagram is showing (explain like I'm 10):**
This blueprint shows all `7` main database notebooks and which columns live inside each one. **Along the top**, `RAW_TRADES` and `RAW_CANDLES` hold raw incoming deliveries with no strict lock rules so bursts never error out, alongside `DIM_PAIR` (our master catalog splitting `BTC-USD` into base `BTC` and quote `USD`). **Along the bottom**, arrows show how dbt turns those raw notes into `4` clean summary notebooks: hourly price bars (`AGG_HOURLY_OHLC`), daily volume totals (`AGG_DAILY_VOLUME`), deduplicated individual trades (`FACT_TRADES`), and an honesty scorecard (`RECONCILIATION`) comparing our volume against Coinbase's official numbers.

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

**What this diagram is showing (explain like I'm 10):**
Picture the **top orange URL box** as the web address bar remembering which coin (`BTC-USD`) and currency (`USD` or `INR`) you picked. Right underneath sits **`base.html`** (the shared top menu frame and filter bar inherited by every tab). Branching across the bottom are the **4 website screens** plugged into that same frame: **Tab 1 (`overview.html`)** shows the home summary & sparklines, **Tab 2 (`live.html`)** streams live ticking prices, **Tab 3 (`analytics.html`)** draws zoomable candlesticks with high-low wicks, and **Tab 4 (`pipeline.html`)** shows database row health & audit results.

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

**What this diagram is showing (explain like I'm 10):**
Think of the **left side** as an honesty traffic light for each day's trading data (`Box 11`): a day starts gray as **`NO_STREAM_DATA`** when we only have Coinbase's official summary, turns orange **`DIVERGENT`** if our live stream missed more than half of the day's trades, and turns green **`OK`** once our captured stream matches closely (`<= 50%` gap). Think of the **right side** as a graceful backup ladder (`Box 13`): the Live card first reads **`postgres_stream`** (`<= 120s` fresh), steps down to **`coinbase_ticker`** if our worker paused, drops safely to **`postgres_cached`** if Coinbase HTTP is offline, or shows **`unavailable`** cleanly without ever crashing the screen.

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

**What this diagram is showing (explain like I'm 10):**
Look at the **two big neighborhoods side by side**: **Left (green Host OS)** holds programs running directly on your computer (`producer.py`, `consumer.py`, and your local `PostgreSQL 18` database on port `5432`). **Right (amber Docker Compose Network)** holds isolated mini-boxes running inside Docker (`kafka` on `:9092`, `airflow` + `airflow-db` on `:8080`, and the optional `dashboard` web server on `:8000`). The colored bridges in the middle show how they talk without bumping into port conflicts: host workers dial **`localhost`**, while Docker containers cross a special bridge called **`host.docker.internal:5432`** (or spin up the dashed fallback `warehouse` box on fresh machines).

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

**What this diagram is showing (explain like I'm 10):**
Follow the `6` checkpoints left-to-right on the top row then left-to-right on the bottom row like an obstacle course before code goes live. **Steps `1–3`** trigger automatically when you push to GitHub: spin up Python `3.12`, install packages, and let `ruff` check code neatness. **Steps `4–5`** run `6` ingestion tests and `10` Django website tests using a lightweight SQLite mock database so tests stay super fast. Finally, **Step `6` (`Box 12`)** builds the Airflow/Django Docker boxes and runs `13` `dbt test` assertions against the real Postgres warehouse to prove real data matches rules.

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

**What this diagram is showing (explain like I'm 10):**
Compare the **left green card (what we chose)** against the **right amber card (alternative)**: **left** gives **dbt** full control over building and indexing analytical tables (`analytics.*`), while Django sticks a *"Read-Only / Look Don't Touch"* badge (`managed = False`) on them and runs clean parameterized SQL in `repository.py`. Letting Django's auto-migrator own warehouse tables (**right**) easily collides whenever dbt rebuilds views and marts.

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

**What this diagram is showing (explain like I'm 10):**
Look at the **left green path** versus the **right amber path**: **left** lets our Kafka consumer unload batches into Bronze Postgres fast without stopping to check locks on every single trade ID, counting on dbt's Silver `stg_trades` (`ROW_NUMBER`) view to sweep away rare duplicates later. The **right alternative** uses heavy engines like Flink + two-phase commits to block duplicates at the door — safer for instant sub-second banking fraud, yet slower and harder to run on one laptop.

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

**What this diagram is showing (explain like I'm 10):**
Compare our **left green card** against the **right amber upgrade card**: **left** runs completely free on one laptop using Docker Compose, 1-broker KRaft Kafka, and PostgreSQL (avoiding file-DB single-writer locks without cloud bills). **Right** shows how each layer swaps cleanly for cloud scale later: Managed MSK + `per_pair` sharded producers, Snowflake or BigQuery via dbt adapter change, and Grafana reading `/metrics/`.

**Files mapped to:** `docker-compose.yml:1-109`, `ingestion/settings.py:28-32`, `README.md:136-156`

**Tradeoff summary:**
- **Built:** Single-host Docker Compose + 1-broker KRaft Kafka + PostgreSQL (zero cloud cost, reproducible locally).
- **Scale path:** Managed MSK + `WS_MODE=per_pair` workers + Snowflake/BigQuery/RDS + Grafana (`README` production roadmap).
