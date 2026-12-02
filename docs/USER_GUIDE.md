# Crypto Lakehouse — Beginner's Complete Setup & User Guide

Welcome to the **Crypto Market Data Lakehouse** guide. This document walks you step-by-step from downloading the repository on a blank machine to running the full streaming + batch + dbt + Django pipeline, and explains every screen, chart, badge, and troubleshooting tip in plain language.

---

## 1. Zero-to-Run Setup Guide (From Download to Live Dashboard)

### Step 1 — Install Prerequisites
Install these three tools before starting:
1. **Git** (`git --version`)
2. **Python 3.12+** (`python --version`)
3. **Docker Desktop** (`docker --version` and `docker compose version`) — make sure Docker Desktop is open and its engine is running before Step 5.

### Step 2 — Download the Project
Clone the repository (or download & extract the ZIP from GitHub) and open a terminal inside the project folder:

```powershell
git clone https://github.com/vinayassrao/Crypto_LakeHouse.git
cd Crypto_LakeHouse
```

### Step 3 — Create and Activate a Virtual Environment (`.venv`)
Always install dependencies inside a local `.venv` so packages stay isolated and do not collide with system Python:

```powershell
python -m venv .venv
```

Activate it in **every** terminal where you run Python commands:
- **Windows PowerShell:**
  ```powershell
  .\.venv\Scripts\Activate.ps1
  ```
  *(If PowerShell blocks `Activate.ps1`, either run `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` once or call `.\.venv\Scripts\python.exe` directly instead of `python`.)*
- **Windows Git Bash:**
  ```bash
  source .venv/Scripts/activate
  ```
- **macOS / Linux:**
  ```bash
  source .venv/bin/activate
  ```

Then install all Python packages (`kafka-python`, `websocket-client`, `psycopg2-binary`, `dbt-postgres`, `django`, `whitenoise`, `gunicorn`, `ruff`):

```powershell
pip install -r requirements.txt
```

> **Common Mistake (`ModuleNotFoundError: No module named 'websocket'`):** If you open a new terminal and type `python ingestion/producer.py` without activating `.venv` first, Windows/macOS runs your global Python instead of `.venv`. Either run `.\.venv\Scripts\Activate.ps1` first or run `.\.venv\Scripts\python.exe ingestion/producer.py`.

### Step 4 — Create Your `.env` Configuration
Copy the template environment file:

```powershell
# PowerShell:
Copy-Item .env.example .env

# macOS / Linux / Git Bash:
cp .env.example .env
```

The defaults in `.env.example` already work locally (`PG_DB=warehouse`, `PG_USER=lake`, `PG_PASSWORD=lakepass`, `KAFKA_BOOTSTRAP_SERVERS=localhost:9092`, `DJANGO_DEBUG=true`).

### Step 5 — Start Infrastructure with Docker Desktop
Choose the Compose command matching how PostgreSQL runs on your machine:

- **If you have NO local PostgreSQL installed on port `5432` (recommended for first-time setup):**
  ```powershell
  docker compose --profile docker-postgres --profile web up -d
  ```
  This starts **5 containers**: `warehouse` (Postgres 16), `kafka` (Apache Kafka 3.8 KRaft), `airflow-db`, `airflow` (Airflow 2.9 + `dbt-postgres`), and `dashboard` (Django + Gunicorn on port `8000`).

- **If you ALREADY run PostgreSQL locally on host port `5432`:**
  ```powershell
  docker compose --profile web up -d
  ```
  `airflow` and `dashboard` automatically connect to your host Postgres via `host.docker.internal:5432` without port conflict.

Verify all containers are healthy (`Up`):

```powershell
docker compose --profile web ps
```

### Step 6 — Start Live Streaming Ingestion (2 Terminals)
Remember: Docker starts the **Kafka broker**, not the Python streaming workers. Open **two terminals**, activate `.venv` in both, and start the producer and consumer:

```powershell
# Terminal 1 — Coinbase WebSocket -> Kafka
.\.venv\Scripts\Activate.ps1
python ingestion/producer.py
```

```powershell
# Terminal 2 — Kafka -> PostgreSQL public.raw_trades
.\.venv\Scripts\Activate.ps1
python ingestion/consumer.py
```

Within seconds you will see live trades (`BTC-USD`, `ETH-USD`, `SOL-USD`, `XRP-USD`, `ADA-USD`, `DOGE-USD`, `BTC-EUR`, `ETH-EUR`, `BTC-GBP`) being published and inserted into `public.raw_trades`.

> **Tip (`WS_MODE`):** By default `WS_MODE=single` subscribes to all pairs on one WebSocket connection. Set `WS_MODE=per_pair` in `.env` to isolate each pair on its own worker thread for high-throughput feeds.

### Step 7 — Run Batch Candles (Airflow) & dbt Transformations
1. **Airflow UI (`http://localhost:8080`, login `airflow` / `airflow`):**
   - Both `daily_candles` and `dbt_transform` are registered unpaused automatically.
   - `daily_candles` fetches the last 350 days of daily OHLCV candles per pair from Coinbase REST (`public.raw_candles`) and automatically triggers `dbt_transform` (`dbt run && dbt test`).
   - You can click **Trigger DAG** on `daily_candles` anytime to load fresh batch candles immediately.
2. **Or run dbt directly from your terminal (whenever new streamed trades arrive):**
   ```powershell
   .\.venv\Scripts\Activate.ps1
   cd dbt
   dbt run --profiles-dir .
   dbt test --profiles-dir .
   cd ..
   ```

### Step 8 — Open the Dashboard
- **Via Docker (`--profile web`):** Open **`http://127.0.0.1:8000/`** right away!
- **Or run Django directly on host (helpful during UI development):**
  ```powershell
  .\.venv\Scripts\Activate.ps1
  python dashboard/manage.py migrate
  python dashboard/manage.py runserver
  ```

---

## 2. Top Bar & Global Filters (Available on Every Page)

### Top Navigation Bar
- **Crypto Lakehouse (Logo):** Returns you to the **Overview** page while keeping your current pair and currency selections.
- **Overview (`/`):** High-level summary of live prices, multi-pair comparison, market overview table, and warehouse health.
- **Live Stream (`/live/`):** Real-time ticking price chart and latest individual trades.
- **Analytics & OHLC (`/analytics/`):** Historical 350-day candlestick charts, hourly OHLC toggle, normalized multi-pair performance, and stream-vs-official volume history.
- **Pipeline & QA (`/pipeline/`):** Warehouse row counts, data-quality reconciliation audit, API endpoints list, and Django Admin access.
- **Admin (`/admin/`):** Opens the Django Admin interface for read-only inspection of `analytics.dim_pair` and `analytics.fact_trades`.

### Global Filter Bar
Selections here automatically reload the current page and **stay active as you switch tabs**:
- **Base Asset:** Picks the primary trading pair shown in charts and detail tables (defaults to `BTC-USD`).
- **Quote:** Filters available pairs by their native quote currency (`All`, `USD`, `EUR`, or `GBP`).
- **FX Display:** Converts prices and notional values into `Native` (each pair's own quote currency), `USD`, `EUR`, `GBP`, `INR`, or `JPY` using live Coinbase exchange rates.
- **`LIVE` Indicator:** Green pulsing dot when auto-polling is active; turns gray when paused on Overview or Live Stream.
- **`↻ Refresh`:** Manually reloads the latest warehouse snapshot from PostgreSQL.

---

## 3. Page-by-Page Walkthrough

### Tab 1: Overview (`/`)
1. **`<PAIR> Live Price` Card (Left):**
   - **Big Price & `%` Badge:** Latest price for your selected **Base Asset** (in your chosen **FX Display** currency) and 24-hour percentage change.
   - **Source Toggle (`Postgres Stream` vs `Coinbase Spot`):**
     - *Postgres Stream (Auto)* reads live trades directly from PostgreSQL `public.raw_trades` while `producer.py` + `consumer.py` are running, and seamlessly falls back to Coinbase's public spot ticker when no recent stream rows exist.
     - *Coinbase Spot* polls Coinbase's public spot ticker directly.
   - **`|| Pause` / `▶ Resume`:** Stops or resumes the 3-second live price refresh.
   - **Normalized Comparison Chart:** Plots 14-day percentage return (`0%` indexed at window start) comparing your chosen **Base Asset** (lead orange curve) against major market benchmarks (`BTC-USD`, `ETH-USD`, `SOL-USD`) on the same `%` scale so coins with vastly different prices (`$60,000` BTC vs `$0.15` ADA) can be compared fairly.
2. **`Multi-Currency Market Overview` Card (Top Right):**
   - Lists tracked pairs matching your **Quote** filter (`Currency`, `Price`, `24h Change`, and 14-day sparklines).
   - **Tip:** Click any pair name to switch the active **Base Asset** across the dashboard.
3. **`Pipeline & Reconciliation Snapshot` Card (Bottom Right):**
   - Live counts of `raw_trades`, `raw_candles`, and `fact_trades`, plus the latest reconciliation status badges (`OK`, `DIVERGENT`, `NO_STREAM_DATA`).

### Tab 2: Live Stream (`/live/`)
1. **`<PAIR> Real-Time Stream` Card (Left):** Displays live price, `UTC` timestamp, Bid/Ask spread (when Spot fallback or Coinbase Spot is active), polling interval selector (`2s` / `5s` / `10s`), `|| Pause` toggle, and live ticking line chart.
2. **`Recent Streamed Trades` Table (Right):** Shows latest individual trades from `analytics.fact_trades` (or `public.raw_trades` once `dbt run` updates `fact_trades`). Note: if you select a pair before running `producer.py` + `consumer.py` for it, this table will read *"No streamed trades yet"* until live trades land.

### Tab 3: Analytics & OHLC (`/analytics/`)
1. **`<PAIR> 350-Day Historical Candles` Card (Left):**
   - **Zoom Controls (`1W`, `1M`, `1Y`, `ALL`):** Adjusts the date window of official daily candles (`analytics.stg_candles`). Updates in-place without reloading sibling charts.
   - **`Hourly OHLC` Button:** Switches to hourly OHLC candlesticks aggregated by dbt from your streamed trades (`analytics.agg_hourly_ohlc`).
   - Green candles = `Close >= Open`; terracotta candles = `Close < Open`. Volume bars sit cleanly underneath.
2. **`Multi-Pair Normalized Performance` Card (Top Right):** Compares `Base Asset` + benchmarks across `7D`, `30D`, or `90D`.
3. **`Daily Volume Ingest History` Card (Bottom Right):** Compares locally streamed daily volume against Coinbase's official daily candle volume over the last 30 days.

### Tab 4: Pipeline & QA (`/pipeline/`)
1. **Top 4 Metric Cards:** `raw_trades · Postgres`, `raw_candles · Batch`, `fact_trades · dbt Mart`, and `Reconciliation Health`.
2. **`Stream vs Official Candles Reconciliation` Table:** Compares your streamed daily volume (`Stream Volume`) vs. Coinbase's official daily candle volume (`Official Volume`).
   - **Why `NO_STREAM_DATA` or `DIVERGENT` Appears (Expected Behavior):**
     - `NO_STREAM_DATA` (Stone gray): An official Coinbase candle exists for that historical date (e.g., the 350-day backfill), but your streaming workers were not running on that day (`raw_trades` has 0 rows for that pair/date).
     - `DIVERGENT` (Terracotta): You streamed live trades for part of that day, so total streamed volume differs by more than `50%` from Coinbase's full-24h official candle volume. Also remember to run `dbt run --profiles-dir .` (or let Airflow run `dbt_transform`) after streaming so `analytics.reconciliation` picks up new `raw_trades`.
     - `OK` (Green): Streamed volume matches official 24h candle volume within `50%` (achieved when `producer.py` + `consumer.py` run continuously across a full UTC day).
3. **`JSON API & Admin Access` Card:** Quick links to all `/api/.../` endpoints (`JSON` badge), `/metrics/` (`PROM` badge for Prometheus), and `/admin/`.

---

## 4. API & Observability Endpoints Reference

| Endpoint | Format | Purpose |
|---|---|---|
| `/api/health/` | JSON | Database connectivity status (`200` up / `503` down) and table row counts |
| `/api/live/?pair=BTC-USD&currency=NATIVE&source=auto` | JSON | Latest live price tick, bid/ask, and rolling stream points |
| `/api/overview/?quote=ALL&currency=NATIVE` | JSON | Market overview across all tracked pairs with 24h change and sparklines |
| `/api/ohlc/?pair=BTC-USD&currency=NATIVE` | JSON | Streamed hourly OHLC aggregates from `analytics.agg_hourly_ohlc` |
| `/api/candles/?pair=BTC-USD&days=350&currency=NATIVE` | JSON | Historical daily OHLCV candles from `analytics.stg_candles` |
| `/api/performance/?pair=BTC-USD&days=30&currency=USD` | JSON | Normalized `%` comparison series across lead pair + benchmarks |
| `/api/reconciliation/?pair=BTC-USD` | JSON | Daily stream vs official volume comparison from `analytics.reconciliation` |
| `/api/daily-volume/?pair=BTC-USD&currency=NATIVE` | JSON | Daily streamed volume and notional totals from `analytics.agg_daily_volume` |
| `/api/pairs/?quote=ALL` | JSON | List of tracked trading pairs and quote currencies |
| `/api/currencies/` | JSON | Supported display currencies and live Coinbase USD FX rates |
| `/metrics/` | Prometheus text | Scrapable gauges (`lakehouse_db_up`, row counts, `lakehouse_reconciliation_ok_ratio`) |
