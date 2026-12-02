# Crypto Lakehouse — User & Navigation Guide

Welcome to the **Crypto Market Data Lakehouse** web dashboard. This guide explains how to move around the interface and what every chart, metric, table, and badge means.

> **Note:** Public market data is ingested for data-engineering demonstration only. Nothing in this app generates trading signals or financial advice.

---

## 1. Top Bar & Global Filters (Available on Every Page)

### Top Navigation Bar
- **Crypto Lakehouse (Logo):** Returns you to the **Overview** page while keeping your current pair and currency selections.
- **Overview (`/`):** High-level summary of live prices, multi-pair trends, and warehouse health.
- **Live Stream (`/live/`):** Real-time ticking price chart and latest individual trades.
- **Analytics & OHLC (`/analytics/`):** Historical 350-day candlestick charts, normalized multi-pair performance, and stream-vs-official volume history.
- **Pipeline & QA (`/pipeline/`):** Warehouse row counts, data-quality reconciliation audit, and direct links to the JSON API and Django Admin.
- **Admin:** Opens the Django Admin interface (`/admin/`) for read-only inspection of `dim_pair` and `fact_trades`.

### Global Filter Bar
Selections here automatically reload the current page and **stay active as you switch tabs**:
- **Base Asset:** Picks the primary trading pair shown in charts and detail tables (defaults to `BTC-USD`).
- **Quote:** Filters available pairs by their native quote currency (`All`, `USD`, `EUR`, or `GBP`).
- **FX Display:** Converts prices and notional values into `Native` (each pair's own quote currency), `USD`, `EUR`, `GBP`, `INR`, or `JPY` using live Coinbase exchange rates.
- **`LIVE` Indicator:** Green pulsing dot when auto-polling is active; turns gray when paused on Overview or Live Stream.
- **`↻ Refresh`:** Manually reloads the latest warehouse snapshot from PostgreSQL.

---

## 2. Page-by-Page Breakdown ("What Tells What")

### Tab 1: Overview (`/`)
Designed as your landing screen to check market movement and pipeline health in one glance:

1. **`<PAIR> Live Price` Card (Left):**
   - **Big Price & `%` Badge:** Shows the latest price for the selected **Base Asset** (in your chosen **FX Display** currency) alongside its 24-hour percentage change from daily candles.
   - **Source Toggle (`Postgres Stream` vs `Coinbase Spot`):**
     - *Postgres Stream (Auto)* reads live trades from PostgreSQL `public.raw_trades` when the Kafka consumer is running, and falls back to Coinbase's spot ticker when no recent stream rows exist.
     - *Coinbase Spot* pulls directly from Coinbase's live spot ticker.
   - **`|| Pause` / `▶ Resume`:** Stops or resumes the 3-second live price refresh.
   - **Normalized Comparison Chart:** Plots percentage change over the last 14 days for up to 3 pairs (e.g., `BTC-USD`, `ETH-USD`, `SOL-USD`) on the same `%` scale so assets with very different prices can be compared side by side.

2. **`Multi-Currency Market Overview` Card (Top Right):**
   - Lists tracked pairs matching your **Quote** filter (`Currency`, `Price`, `24h Change`, and a `Trend (14d)` sparkline).
   - **Tip:** Click any pair name in this table to switch the active **Base Asset** across the dashboard.

3. **`Pipeline & Reconciliation Snapshot` Card (Bottom Right):**
   - **Pipeline Metrics:** Live counts of `raw_trades` (streaming landing table), `raw_candles` (daily batch table), and `fact_trades` (cleaned dbt mart).
   - **Data Quality Alerts:** Latest reconciliation status badges (`OK`, `DIVERGENT`, `NO_STREAM_DATA`) with a `View all →` link to **Pipeline & QA**.

---

### Tab 2: Live Stream (`/live/`)
Focused on real-time tick-by-tick monitoring:

1. **`<PAIR> Real-Time Stream` Card (Left):**
   - **Price, 24h `%` Badge, and Status Line:** Shows the active feed source (`Postgres Stream`, `Postgres Cached`, or `Coinbase Spot`), the latest update timestamp (`UTC`), and live `Bid / Ask` spread when using Coinbase Spot.
   - **Controls:** Switch between `Postgres Stream` and `Coinbase Spot`, `|| Pause` / `▶ Resume` live updates, or change the polling interval (`2s`, `5s`, or `10s`).
   - **Real-Time Area Chart:** Updates smoothly in place without reloading the page.

2. **`Recent Streamed Trades` Table (Right):**
   - Displays the latest individual trades from `analytics.fact_trades` for the selected pair:
     - **Time (UTC):** Trade execution time (`HH:MM:SS`).
     - **Price:** Execution price converted to your **FX Display** currency.
     - **Size:** Asset quantity traded.
     - **Side:** `Buy` (green) or `Sell` (terracotta).

---

### Tab 3: Analytics & OHLC (`/analytics/`)
Focused on multi-day historical price action and ingestion completeness:

1. **`<PAIR> 350-Day Historical Candles` Card (Left):**
   - **Zoom Controls (`1W`, `1M`, `1Y`, `ALL`):** Adjusts the date window of official daily candles (`analytics.stg_candles`).
   - **`Hourly OHLC` Button:** Toggles the chart between official daily candles and hourly OHLC buckets built from your streamed trades (`analytics.agg_hourly_ohlc`).
   - **Candlestick Chart:** Green bars/wicks indicate days where `Close >= Open`; terracotta bars/wicks indicate `Close < Open`. Hover any candle to inspect exact `O / H / L / C` values.
   - **Daily Trading Volume Subplot:** Bar chart directly underneath showing trading volume aligned to the same dates.

2. **`Multi-Pair Normalized Performance` Card (Top Right):**
   - Compares percentage returns across multiple pairs over `7D`, `30D`, or `90D` from `analytics.stg_candles`.

3. **`Daily Volume Ingest History` Card (Bottom Right):**
   - Compares how much volume your streaming pipeline captured (`Postgres Stream`, charcoal bars) against the exchange's official daily total (`Official Candle`, terracotta bars) over the last 30 days, along with `Avg Official` and `Avg Stream` summaries.

---

### Tab 4: Pipeline & QA (`/pipeline/`)
Focused on data-engineering observability, quality gates, and API access:

1. **Top 4 Warehouse Metric Cards:**
   - **`raw_trades · Postgres`:** Total raw trade rows ingested via Kafka (with `LIVE` badge).
   - **`raw_candles · Batch`:** Total raw daily candle rows loaded via Airflow.
   - **`fact_trades · dbt Mart`:** Deduplicated, validated trade rows in `analytics.fact_trades`.
   - **`Reconciliation Health`:** Percentage of streamed days marked `OK`, plus exact counts of `OK`, `Divergent`, and `No Stream` days.

2. **`Stream vs Official Candles Reconciliation` Table (Left):**
   - Compares your streamed daily volume (`Stream Volume`) against Coinbase's official daily candle volume (`Official Volume`) and calculates the percentage difference (`Diff`).
   - **Status Badges:**
     - `OK` (Green): Streamed volume is within `50%` of official exchange volume.
     - `DIVERGENT` (Terracotta): Streamed volume differs from official volume by more than `50%` (expected on days when the stream only ran for part of the day).
     - `NO_STREAM_DATA` (Stone gray): Official candle exists for that date, but no trades were streamed locally that day.

3. **`JSON API & Admin Access` Card (Right):**
   - One-click links to the backend JSON endpoints (`/api/health/`, `/api/live/`, `/api/overview/`, `/api/ohlc/`, `/api/candles/`, `/api/reconciliation/`) plus the **Open Django Admin ↗** button (`/admin/`).

---

## 3. All JSON Endpoints Reference

| Endpoint | Purpose |
|---|---|
| `/api/health/` | Database connectivity status and row counts across raw & analytics tables |
| `/api/live/?pair=BTC-USD&currency=NATIVE&source=auto` | Latest live price tick, bid/ask, and rolling stream points |
| `/api/overview/?quote=ALL&currency=NATIVE` | Market overview across all tracked pairs with 24h change and sparklines |
| `/api/ohlc/?pair=BTC-USD&currency=NATIVE` | Streamed hourly OHLC aggregates from `analytics.agg_hourly_ohlc` |
| `/api/candles/?pair=BTC-USD&days=350&currency=NATIVE` | Historical daily OHLCV candles from `analytics.stg_candles` |
| `/api/reconciliation/?pair=BTC-USD` | Daily stream vs official volume comparison from `analytics.reconciliation` |
| `/api/daily-volume/?pair=BTC-USD&currency=NATIVE` | Daily streamed volume and notional totals from `analytics.agg_daily_volume` |
| `/api/pairs/?quote=ALL` | List of tracked trading pairs and quote currencies |
| `/api/currencies/` | Supported display currencies and live Coinbase USD FX rates |
| `/metrics/` | Prometheus text metrics (`lakehouse_db_up`, row counts, reconciliation OK ratio) |
