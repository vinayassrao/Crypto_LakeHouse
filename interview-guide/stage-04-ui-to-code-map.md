# Stage 4: UI to Code Map

> **Goal of this stage:** If an interviewer opens any tab in the live app, points at a chart, number, button, or dropdown, and asks *"Where does this come from in the code?"*, you can answer within seconds using the live screenshots and lookup tables below. Every component references the locked **Stage 1.5** architecture boxes (`1`–`15`) and arrows (`A`–`T`).

---

## How the UI Talks to the Backend (Boxes `13`–`15`, Arrows `N`–`T`)

The dashboard runs as a **Django** application served locally via Django's dev server (or **Gunicorn + WhiteNoise** in Docker — Box `13`, `dashboard/config/settings.py:34-43`). Every visible screen in **Box `14` (`Browser UI + Chart.js`)** uses two communication modes across **Arrow `Q` (`[13] <-> [14]`)**:

1. **Server-Side Rendering (SSR) on full page loads:** Clicking a navigation tab or changing a filter in the top bar submits an HTTP `GET` request. A view function in `dashboard/lakehouse/views.py` gathers Python context dictionaries, Django renders an HTML template extending `base.html`, and embedded `json_script` blocks seed the initial Chart.js canvases without a loading spinner (`dashboard/lakehouse/templates/lakehouse/overview.html:124`, `dashboard/lakehouse/templates/lakehouse/live.html:83`, `dashboard/lakehouse/templates/lakehouse/analytics.html:70-73`).
2. **Client-Side JSON Polling & AJAX Toggles (`fetch`):** Once loaded, Overview and Live Stream poll `/api/live/` on an interval, while Analytics & OHLC swaps zoom windows (`1W`/`1M`/`1Y`/`ALL`), toggles `Hourly OHLC`, and switches multi-pair windows (`7D`/`30D`/`90D`) via `fetch()` + `history.replaceState()` without reloading the browser tab (`dashboard/lakehouse/templates/lakehouse/analytics.html:213-281`, `dashboard/lakehouse/templates/lakehouse/analytics.html:317-332`).

### Quick Architecture Reminders for Every Table Below

- **Arrow `N` (`[9] -> [13]`):** Direct SQL reads from Bronze PostgreSQL tables (`public.raw_trades`, `public.raw_candles`) for sub-minute tick streams and raw table counts.
- **Arrow `O` (`[10]`/`[11] -> [13]`):** SQL queries and unmanaged Django ORM reads from dbt-managed views/tables in schema `analytics` (`stg_candles`, `dim_pair`, `fact_trades`, `agg_hourly_ohlc`, `agg_daily_volume`, `reconciliation`).
- **Arrow `P` (`[2] -> [13]`):** Live HTTPS `GET` calls from Django to Coinbase Exchange spot ticker and Coinbase USD FX rates (`dashboard/lakehouse/market_feed.py:12-32`, `dashboard/lakehouse/currency.py:115-144`).
- **Arrow `T` (`[15] -> [13]`):** Prometheus scraping `GET /metrics/` plain-text exposition gauges (`dashboard/lakehouse/views.py:454-459`).

> **Live Capture Verification Note:** Every screenshot in `interview-guide/assets/screens/` was captured from the running Django dashboard (`http://127.0.0.1:8000`) connected to PostgreSQL (`76,433` rows in `public.raw_trades`, `8,400` rows in `public.raw_candles`, `5,990` rows in `analytics.fact_trades`) with zero browser console errors.

---

## Shared Header, Filter Bar & Alert Banners (`base.html`)

Every screen (`Overview`, `Live Stream`, `Analytics & OHLC`, `Pipeline & QA`) inherits the same top navigation bar and global filter bar from `dashboard/lakehouse/templates/lakehouse/base.html:285-351`.

| UI Element | What It Does | Template / Client Code (`file:line`) | View / Handler (`file:line`) | Underlying Source (Box / Arrow) |
|---|---|---|---|---|
| **Logo + `Crypto Lakehouse` brand link** | Displays the brand mark via Django static files and links back to `/` while preserving `?pair=...&quote=...&currency=...`. | `dashboard/lakehouse/templates/lakehouse/base.html:8`, `dashboard/lakehouse/templates/lakehouse/base.html:287-290` (`{% static 'lakehouse/logo.jpg' %}`) | `dashboard/config/settings.py:36`, `dashboard/config/settings.py:96-101` (`WhiteNoiseMiddleware`), `dashboard/lakehouse/views.py:90` (`query_suffix`) | Static file in `dashboard/lakehouse/static/lakehouse/logo.jpg` served by WhiteNoise / Django (`Box 13`) |
| **Navbar tabs (`Overview`, `Live Stream`, `Analytics & OHLC`, `Pipeline & QA`)** | Highlights active tab (`active_tab`) and navigates to `/`, `/live/`, `/analytics/`, `/pipeline/` with current filter query params attached (`{{ query_suffix }}`). | `dashboard/lakehouse/templates/lakehouse/base.html:291-296` | `dashboard/lakehouse/urls.py:8-11`, `dashboard/lakehouse/views.py:75-108` (`_base_context`) | `Box 13` routing (`Arrow Q`) |
| **Navbar `Admin` link** | Opens Django's built-in admin portal (`/admin/`). | `dashboard/lakehouse/templates/lakehouse/base.html:297-299` | `dashboard/config/urls.py:5` (`admin.site.urls`) | `Box 13` session auth + unmanaged ORM models (`Box 11` via `Arrow O`) |
| **Chart.js 4.4.4 CDN script** | Loads `chart.umd.min.js` once in `<head>` so every tab can render line, bar, sparkline, and custom-wick candlestick charts. | `dashboard/lakehouse/templates/lakehouse/base.html:9` | Client-side `<script>` blocks in child templates | External CDN (`cdn.jsdelivr.net`) parsed by `Box 14` |
| **`Base Asset:` dropdown (`pair`)** | Selects active trading pair (`ADA-USD`, `BTC-EUR`, `BTC-GBP`, `BTC-USD`, `DOGE-USD`, `ETH-EUR`, `ETH-USD`, `SOL-USD`, `XRP-USD`). Auto-submits GET form on change. | `dashboard/lakehouse/templates/lakehouse/base.html:306-313` (`onchange="this.form.submit()"`) | `dashboard/lakehouse/views.py:7-14` (`_selected_pair`), `dashboard/lakehouse/views.py:78-82` (`get_pairs`) | `analytics.dim_pair` fallback to `fact_trades` / `reconciliation` / `DEFAULT_PAIRS` (`Box 11` via `Arrow O`, `dashboard/lakehouse/repository.py:68-78`) |
| **`Quote:` dropdown (`quote`)** | Filters available pairs by quote currency (`ALL`, `USD`, `EUR`, `GBP`) and resubmits the GET form. | `dashboard/lakehouse/templates/lakehouse/base.html:314-322` | `dashboard/lakehouse/views.py:17-22` (`_selected_quote`), `dashboard/lakehouse/currency.py:63-79` (`get_quote_currencies`, `filter_pairs_by_quote`) | Derived dynamically from `all_pairs` (`Box 11` / `currency.py`) |
| **`FX Display:` dropdown (`currency`)** | Converts displayed prices across `Native`, `USD`, `EUR`, `GBP`, `INR`, or `JPY` using a USD pivot rate table. | `dashboard/lakehouse/templates/lakehouse/base.html:323-332` | `dashboard/lakehouse/views.py:25-28`, `dashboard/lakehouse/views.py:43-49` (`_resolve_display_fx`), `dashboard/lakehouse/currency.py:82-144` (`get_fx_rates`, `convert_amount`) | Live Coinbase FX API `https://api.coinbase.com/v2/exchange-rates?currency=USD` (`Box 2` via `Arrow P`, 300s thread-safe TTL cache) |
| **`LIVE` chip (`#globalLiveBadge`)** | Shows green live pulse while polling is active; receives `.paused` class (CSS visual mute) when the user clicks `\|\| Pause`. | `dashboard/lakehouse/templates/lakehouse/base.html:335`, `dashboard/lakehouse/templates/lakehouse/overview.html:229`, `dashboard/lakehouse/templates/lakehouse/live.html:213` | Browser DOM class toggle | `Box 14` local UI state |
| **`↻ Refresh` button** | Submits the `#globalFilterForm` GET form, performing a clean server-rendered page reload with current filters. | `dashboard/lakehouse/templates/lakehouse/base.html:336` (`type="submit"`) | Active page view in `dashboard/lakehouse/views.py:124-310` | Same sources as current tab |
| **DB / dbt Missing Alert Banners** | Hidden when healthy; displays amber/red warning if PostgreSQL is unreachable or `analytics` dbt marts are missing (`None` counts). | `dashboard/lakehouse/templates/lakehouse/base.html:340-351` | `dashboard/lakehouse/views.py:77`, `dashboard/lakehouse/repository.py:40-65` (`get_pipeline_status`) | `safe_count()` against `public.raw_*` (`Arrow N`) and `analytics.*` (`Arrow O`) |

---

## Screen 1: Overview (`/` — `assets/screens/01-overview.png`)

![Overview Tab Screenshot](assets/screens/01-overview.png)

### What We Observed on Screen

- **Page title & URL:** `Overview · Crypto Lakehouse` at `http://127.0.0.1:8000/?pair=BTC-USD&quote=ALL&currency=USD`.
- **Hero card (`BTC-USD Live Price`):** Readout shows **`$59,671.63`** with **`+0.46%`** green badge, segmented toggle set to **`Postgres Stream`**, **`|| Pause`** button, and Chart.js normalized percentage comparison lines (`BTC-USD`, `ETH-USD`, `SOL-USD` spanning `2026-11-19` to `2026-12-01` across `0%` down to `-8%`).
- **Right top card (`Multi-Currency Market Overview`):** Displays `Display: USD` and 6 rows (`ADA-USD` `$0.1491` `-0.20%`, `BTC-EUR` `$59,791.43` `+0.40%`, `BTC-GBP` `$59,865.82` `+0.33%`, `BTC-USD` `$59,959.76` `+0.46%`, `DOGE-USD` `$0.0592` `+0.38%`, `ETH-EUR` `$1,677.38` `+0.86%`) each with a filled 14-day sparkline.
- **Right bottom card (`Pipeline & Reconciliation Snapshot`):** Shows `raw_trades` (`76,433`), `raw_candles` (`8,400`), `fact_trades` (`5,990`), and the top 3 `Data Quality Alerts` (`ADA-USD`, `BTC-EUR`, `BTC-GBP` all `DIVERGENT`).

> **Why Hero Live Price (`$59,671.63`) can differ from Overview Table `BTC-USD` (`$59,959.76`):** On the captured screenshot, the Hero card (`#ovLivePrice`) polls `/api/live/`, which automatically falls back to live Coinbase Spot (`dashboard/lakehouse/market_feed.py:16`) when the latest Postgres trade is over `120` seconds old (`dashboard/lakehouse/services.py:280-291`, `dashboard/lakehouse/services.py:328-346`), while the `Multi-Currency Market Overview` table displays the latest closed aggregate bar from `analytics.agg_hourly_ohlc` / `analytics.stg_candles` (`dashboard/lakehouse/repository.py:290-312`) `[From commits/docs]`.

### Overview Element-to-Code Lookup

| UI Element | What It Does | Component (`file:line`) | Handler / API (`file:line`) | Data Source (Box / Arrow) |
|---|---|---|---|---|
| **Hero price (`#ovLivePrice`)** | Displays initial latest price formatted via `fmt_price`, then updates every 3 seconds via JS fetch without page reload. | `dashboard/lakehouse/templates/lakehouse/overview.html:13-15`, `dashboard/lakehouse/templates/lakehouse/overview.html:190-215`, `dashboard/lakehouse/templatetags/lakehouse_extras.py:20-26` | Initial SSR: `dashboard/lakehouse/views.py:140-155`; Poll: `dashboard/lakehouse/views.py:437-451` (`live_api`) | `dashboard/lakehouse/services.py:366-395`: `public.raw_trades` if <=120s (`Box 9`, `Arrow N`), else live Coinbase ticker (`Box 2`, `Arrow P`) |
| **24h change badge (`+0.46%`)** | Shows server-calculated 24-hour percent change in green (`badge-up`) or terracotta (`badge-down`). | `dashboard/lakehouse/templates/lakehouse/overview.html:16-20`, `dashboard/lakehouse/templatetags/lakehouse_extras.py:47-54` | `dashboard/lakehouse/views.py:156`, `dashboard/lakehouse/services.py:242-246` | Last 2 closes of `analytics.stg_candles` (`Box 10` via `Arrow O`) |
| **`Postgres Stream` / `Coinbase Spot` toggle (`#ovSourceToggle`)** | Switches polling `ovSource` between `auto` (Postgres if fresh <=120s, else Coinbase fallback) and forced `coinbase`, triggering `pollOverviewLive()` immediately. | `dashboard/lakehouse/templates/lakehouse/overview.html:25-28`, `dashboard/lakehouse/templates/lakehouse/overview.html:217-224` | `dashboard/lakehouse/views.py:441-450` (`source=auto\|coinbase`) | `dashboard/lakehouse/services.py:328-363` (`_resolve_latest_tick`) |
| **`\|\| Pause` / `▶ Resume` (`#ovPauseBtn`)** | Flips `ovPaused` boolean, updates button text and `#globalLiveBadge`, and stops/resumes 3s polling. | `dashboard/lakehouse/templates/lakehouse/overview.html:29`, `dashboard/lakehouse/templates/lakehouse/overview.html:226-231` | Client JS only (`pollOverviewLive` early return at `dashboard/lakehouse/templates/lakehouse/overview.html:194`) | `Box 14` client state |
| **Hero multi-pair comparison chart (`#ovHeroChart`)** | Renders 14-day percentage-return curves (normalized to day 0 = 0%) for up to 3 pairs (`BTC-USD`, `ETH-USD`, `SOL-USD` by default) with `fill: false`. | `dashboard/lakehouse/templates/lakehouse/overview.html:33`, `dashboard/lakehouse/templates/lakehouse/overview.html:124-158` | `dashboard/lakehouse/views.py:52-72`, `dashboard/lakehouse/views.py:137-139`, `dashboard/lakehouse/services.py:164-193` | `analytics.stg_candles` via `repository.get_multi_pair_candle_rows(..., limit_days=14)` (`Box 10`, `Arrow O`) |
| **Market Overview table rows & pair links** | Shows up to 6 rows (`slice:":6"`). Clicking a pair name (e.g. `BTC-EUR`) navigates to `?pair=<id>&quote=...&currency=...`. | `dashboard/lakehouse/templates/lakehouse/overview.html:44-74`, `dashboard/lakehouse/templates/lakehouse/overview.html:54-64` | `dashboard/lakehouse/views.py:132-136`, `dashboard/lakehouse/services.py:219-263` (`get_multi_pair_overview`) | `repository.get_overview_aggregates` + `get_multi_pair_candle_rows` across `stg_candles`, `agg_hourly_ohlc`, `agg_daily_volume`, `reconciliation` (`Boxes 10–11`, `Arrow O`) |
| **14d sparkline canvases (`canvas.sparkline`)** | Draws lightweight 90×26px mini area charts colored sage-green (`data-up="1"`) or terracotta (`data-up="0"`). | `dashboard/lakehouse/templates/lakehouse/overview.html:66`, `dashboard/lakehouse/templates/lakehouse/overview.html:160-185` | `dashboard/lakehouse/services.py:236-240` (`sparkline` list serialized in row data) | Last 14 daily closes from `analytics.stg_candles` (`Box 10`, `Arrow O`) |
| **`View all →` link** | Opens the full `Pipeline & QA` page keeping the active global filters (`query_suffix`). | `dashboard/lakehouse/templates/lakehouse/overview.html:80` | `dashboard/lakehouse/urls.py:11` -> `dashboard/lakehouse/views.py:268` | Same as Pipeline & QA screen (`Box 13`) |
| **`Pipeline Metrics` (`raw_trades`, `raw_candles`, `fact_trades`)** | Displays comma-formatted row counts; `#ovRawTrades` also updates live every 3s from `/api/live/` (`data.raw_trades_total`). | `dashboard/lakehouse/templates/lakehouse/overview.html:87-99`, `dashboard/lakehouse/templates/lakehouse/overview.html:209-211`, `dashboard/lakehouse/templatetags/lakehouse_extras.py:30-34` | SSR: `dashboard/lakehouse/views.py:77` -> `dashboard/lakehouse/repository.py:40-65`; Poll: `dashboard/lakehouse/services.py:391` | `safe_count("public.raw_trades")` / `raw_candles` (`Arrow N`) & `analytics.fact_trades` (`Arrow O`) |
| **`Data Quality Alerts` badges** | Lists the top 3 (`slice:":3"`) most recent rows from `analytics.reconciliation` (`OK`, `DIVERGENT`, `NO_STREAM_DATA`). | `dashboard/lakehouse/templates/lakehouse/overview.html:106-113` | `dashboard/lakehouse/views.py:143`, `dashboard/lakehouse/services.py:117-128` | `repository.get_reconciliation_rows(None, limit=8)` on `analytics.reconciliation` (`Box 11`, `Arrow O`) |
| **3-second background poller** | Calls `pollOverviewLive()` immediately on load and every `3000ms` using `AbortController` to cancel superseded requests. | `dashboard/lakehouse/templates/lakehouse/overview.html:187-235` | `dashboard/lakehouse/views.py:437-451` (`/api/live/`) | `services.get_live_stream_snapshot` (`Boxes 2 & 9`) |

---

## Screen 2: Live Stream (`/live/` — `assets/screens/02-live-stream.png`)

![Live Stream Tab Screenshot](assets/screens/02-live-stream.png)

### What We Observed on Screen

- **Page title & URL:** `Live Stream · Crypto Lakehouse` at `http://127.0.0.1:8000/live/?pair=BTC-USD&quote=ALL&currency=USD`.
- **Left card (`BTC-USD Real-Time Stream`):** Headline shows **`$59,691.40`**, **`+0.46%`**, metadata subtitle **`Coinbase Spot · Updated 22:30:01 UTC · Bid $59,692.54 / Ask $59,692.55`**, active `Postgres Stream` / `Coinbase Spot` toggle, `|| Pause`, and `Poll: 2s` selector. Notice on the chart how older stored Postgres points around `$59,803` transition right into live Coinbase Spot ticks around `$59,683`–`$59,691`.
- **Right card (`Recent Streamed Trades`):** Lists 18 recent trades from `analytics.fact_trades` formatted with `Time (UTC)`, `Price (USD)`, `Size`, and green `Buy` / terracotta `Sell` side colors.

> **Important behavioral distinction:** When `pollLive()` fetches `/api/live/` every `2s`/`5s`/`10s`, it updates `#livePriceValue`, `#liveMetaText`, and `#liveStreamChart`, whereas `#recentTradesBody` (`Recent Streamed Trades`) is server-rendered from `analytics.fact_trades` (`dashboard/lakehouse/views.py:182-184`) and only updates on full page load / `↻ Refresh` (`dashboard/lakehouse/templates/lakehouse/live.html:64-75`, `dashboard/lakehouse/templates/lakehouse/live.html:152-191`) `[From commits/docs]`. Notice also how in `auto` mode, if `public.raw_trades` has stored points older than 120s, `get_live_stream_snapshot` returns both historical `points` (`raw_trades`) and a `coinbase_ticker` `latest`, so `dashboard/lakehouse/templates/lakehouse/live.html:178-184` appends the new live tick onto the existing stored curve!

### Live Stream Element-to-Code Lookup

| UI Element | What It Does | Component (`file:line`) | Handler / API (`file:line`) | Data Source (Box / Arrow) |
|---|---|---|---|---|
| **Live price readout (`#livePriceValue`)** | Shows large live price (`$59,691.40`), updating smoothly on each `pollLive()` response via `formatMoney()`. | `dashboard/lakehouse/templates/lakehouse/live.html:13`, `dashboard/lakehouse/templates/lakehouse/live.html:99-104`, `dashboard/lakehouse/templates/lakehouse/live.html:165` | SSR: `dashboard/lakehouse/views.py:194-198`; Poll: `dashboard/lakehouse/views.py:437-451` | `services.get_live_stream_snapshot` (`Boxes 2 & 9`) |
| **24h percentage badge** | Shows daily close-to-close percentage change next to live price. | `dashboard/lakehouse/templates/lakehouse/live.html:14-18` | `dashboard/lakehouse/views.py:185-188`, `dashboard/lakehouse/services.py:242-246` | `analytics.stg_candles` (`Box 10`, `Arrow O`) |
| **Stream metadata line (`#liveMetaText`)** | Prints resolved source (`Postgres Stream`, `Coinbase Spot`, or `Postgres Cached`), UTC time (`shortTime()`), and Bid/Ask spread when returned by Coinbase ticker. | `dashboard/lakehouse/templates/lakehouse/live.html:20-22`, `dashboard/lakehouse/templates/lakehouse/live.html:167-172` | `dashboard/lakehouse/services.py:318-363` (`_resolve_latest_tick`), `dashboard/lakehouse/market_feed.py:25-28` | Coinbase Spot `/products/<pair>/ticker` (`Box 2`, `Arrow P`) or `public.raw_trades` (`Box 9`, `Arrow N`) |
| **`Postgres Stream` / `Coinbase Spot` toggle (`#liveSourceToggle`)** | Sets `sourceMode` (`"auto"` vs `"coinbase"`) and calls `pollLive()` right away. Under `"coinbase"`, backend skips `raw_trades` query and fetches only Coinbase REST spot ticks. | `dashboard/lakehouse/templates/lakehouse/live.html:26-29`, `dashboard/lakehouse/templates/lakehouse/live.html:201-208` | `dashboard/lakehouse/views.py:441-450`, `dashboard/lakehouse/services.py:378` | Toggle controls `Boxes 9 & 2` priority |
| **`\|\| Pause` / `▶ Resume` (`#livePauseBtn`)** | Pauses/resumes `setInterval(pollLive, ms)`, toggles button label and `#globalLiveBadge`. | `dashboard/lakehouse/templates/lakehouse/live.html:31`, `dashboard/lakehouse/templates/lakehouse/live.html:210-216` | `dashboard/lakehouse/templates/lakehouse/live.html:153`, `dashboard/lakehouse/templates/lakehouse/live.html:193-199` | `Box 14` client timer |
| **`Poll:` interval dropdown (`#livePollSelect`)** | Changes live polling frequency between `2000ms` (`2s`, default), `5000ms` (`5s`), and `10000ms` (`10s`) via `resetTimer()`. | `dashboard/lakehouse/templates/lakehouse/live.html:32-39`, `dashboard/lakehouse/templates/lakehouse/live.html:193-199`, `dashboard/lakehouse/templates/lakehouse/live.html:218` | Client JS timer + `dashboard/lakehouse/views.py:437` | `Box 14` polling interval into `Arrow Q` |
| **Real-Time Stream area chart (`#liveStreamChart`)** | Initialized from `live-init-json` (`points` up to 60 trades). On updates: replaces array when `postgres_stream`, or pushes rolling tick capped at `60` points (`shift()`) and calls `chart.update("none")` with `animation: false`. | `dashboard/lakehouse/templates/lakehouse/live.html:45`, `dashboard/lakehouse/templates/lakehouse/live.html:83-150`, `dashboard/lakehouse/templates/lakehouse/live.html:174-187` | SSR: `dashboard/lakehouse/views.py:179-181`; Poll: `services.get_live_stream_snapshot` | `repository.get_raw_trade_points(pair, limit=60)` on `public.raw_trades` (`Box 9`, `Arrow N`) + `Box 2` spot ticks (`Arrow P`) |
| **`Recent Streamed Trades` table (`#recentTradesBody`)** | Server-renders up to `18` deduplicated trades showing UTC `HH:MM:SS` (`time_hms`), FX-converted price, 4-decimal size, and `Buy`/`Sell` class (`pos`/`neg`). | `dashboard/lakehouse/templates/lakehouse/live.html:49-78`, `dashboard/lakehouse/templatetags/lakehouse_extras.py:63-67` | `dashboard/lakehouse/views.py:182-184`, `dashboard/lakehouse/services.py:196-216` | `repository.get_recent_trade_rows(pair, limit=18)` on `analytics.fact_trades` (`Box 11`, `Arrow O`) |

---

## Screen 3: Analytics & OHLC — Daily vs Hourly Modes (`/analytics/`)

### Daily Candlestick Mode (`assets/screens/03-analytics-ohlc.png`)

![Analytics and OHLC Daily View Screenshot](assets/screens/03-analytics-ohlc.png)

### Hourly OHLC AJAX Toggle State (`assets/screens/07-analytics-hourly-toggle.png`)

![Analytics Hourly OHLC Toggle Screenshot](assets/screens/07-analytics-hourly-toggle.png)

### What We Observed on Screen

- **Daily View (`03-analytics-ohlc.png`, `?pair=BTC-USD&quote=ALL&currency=USD&zoom=1W`):**
  - Left card title: **`BTC-USD 350-Day Historical Candles (USD)`**, zoom **`1W`** active, **`Hourly OHLC`** unselected.
  - Chart renders 7 floating OHLC body bars (`2026-11-26` to `2026-12-02`, y-axis `57,429.0` to `62,470.2`) with vertical high-low wicks drawn directly on canvas by the custom Chart.js plugin `wickPlugin` (`candlestickWicks`), paired with a synchronized `Daily Trading Volume` bar chart below (`0` to `20,000`).
  - Right top (`Multi-Pair Normalized Performance`): **`30D`** selected, lines for `BTC-USD`, `ETH-USD`, `SOL-USD` (`-30%` to `+10%`).
  - Right bottom (`Daily Volume Ingest History`): **`Avg Official: 11,539.63 · Avg Stream: 1.4770`** and grouped daily bar chart comparing dark charcoal `Postgres Stream` bars vs terracotta `Official Candle` bars.
- **After Clicking `Hourly OHLC` (`07-analytics-hourly-toggle.png`):**
  - URL updates in-place (zero reload) to `?pair=BTC-USD&quote=ALL&currency=USD&zoom=1W&perf_days=30&hourly=1`.
  - Button turns dark (`btn-dark`) reading **`Showing: Hourly OHLC`**, headings switch to **`BTC-USD Hourly OHLC (USD)`** and **`Hourly Trading Volume`**, and Chart.js re-renders `2` hourly bars fetched live from `/api/ohlc/` (`2026-11-25 03:30` and `2026-12-02 12:30`, volume ~`22`).

### Analytics & OHLC Element-to-Code Lookup

| UI Element | What It Does | Component (`file:line`) | Handler / API (`file:line`) | Data Source (Box / Arrow) |
|---|---|---|---|---|
| **Candles card heading (`#candleTitle`)** | Shows `<PAIR> 350-Day Historical Candles (<CURR>)` in Daily mode, or switches dynamically to `<PAIR> Hourly OHLC (<CURR>)` in Hourly mode. | `dashboard/lakehouse/templates/lakehouse/analytics.html:10-12`, `dashboard/lakehouse/templates/lakehouse/analytics.html:252-254` | SSR: `dashboard/lakehouse/views.py:210-265`; AJAX: `candles_api` / `ohlc_api` | Computed from view/JS `useHourly` state |
| **Zoom buttons (`#zoomControls`: `1W`, `1M`, `1Y`, `ALL`)** | Sets `currentZoom` and `days` (`7`, `30`, `365`, `365`), forces `useHourly = false`, calls `/api/candles/?days=...`, redraws both charts, and updates the browser URL via `syncUrlParams()`. | `dashboard/lakehouse/templates/lakehouse/analytics.html:14-19`, `dashboard/lakehouse/templates/lakehouse/analytics.html:213-222`, `dashboard/lakehouse/templates/lakehouse/analytics.html:243-272` | `dashboard/lakehouse/views.py:217-229` (SSR), `dashboard/lakehouse/views.py:376-390` (`candles_api`) | `repository.get_candle_rows(pair, limit=days)` on `analytics.stg_candles` (`Box 10`, `Arrow O`) |
| **`Hourly OHLC` toggle button (`#hourlyToggleBtn`)** | Flips `useHourly` (`true`/`false`), toggles `btn-dark` style & text (`Showing: Hourly OHLC`), fetches `/api/ohlc/` (or `/api/candles/` when toggled back), and sets `&hourly=1\|0` in the address bar. | `dashboard/lakehouse/templates/lakehouse/analytics.html:20-22`, `dashboard/lakehouse/templates/lakehouse/analytics.html:243-259`, `dashboard/lakehouse/templates/lakehouse/analytics.html:274-281` | `dashboard/lakehouse/views.py:224`, `dashboard/lakehouse/views.py:230-232` (SSR), `dashboard/lakehouse/views.py:361-373` (`ohlc_api`) | `repository.get_hourly_ohlc_rows(pair)` on `analytics.agg_hourly_ohlc` (`Box 11`, `Arrow O`) |
| **Candlestick chart (`#candleChart`) + `wickPlugin`** | Uses Chart.js floating bars (`data: [open, close]`) colored sage if `close >= open` else terracotta, padded y-bounds (`computeCandleBounds`, 8% span margin), and custom `afterDatasetsDraw` canvas plugin `candlestickWicks` drawing `high`–`low` wicks + OHLC hover tooltips. | `dashboard/lakehouse/templates/lakehouse/analytics.html:27`, `dashboard/lakehouse/templates/lakehouse/analytics.html:103-189`, `dashboard/lakehouse/templates/lakehouse/analytics.html:224-241` | Data seeded via `candles-json` / `hourly-json` or refreshed via `/api/candles/` / `/api/ohlc/` | `analytics.stg_candles` (`Box 10`) or `analytics.agg_hourly_ohlc` (`Box 11`, `Arrow O`) |
| **Volume bar sub-chart (`#candleVolChart` & `#volumeLabel`)** | Renders synchronized green/terracotta volume bars matching each candlestick's bullish/bearish color and label (`Daily Trading Volume` vs `Hourly Trading Volume`). | `dashboard/lakehouse/templates/lakehouse/analytics.html:29-34`, `dashboard/lakehouse/templates/lakehouse/analytics.html:191-210`, `dashboard/lakehouse/templates/lakehouse/analytics.html:235-240`, `dashboard/lakehouse/templates/lakehouse/analytics.html:255-257` | Same dataset `volume` field returned by `candles_api` / `ohlc_api` | `analytics.stg_candles` / `analytics.agg_hourly_ohlc` (`Boxes 10–11`) |
| **`Multi-Pair Normalized Performance` (`#perfControls`: `7D`, `30D`, `90D`, `#perfChart`)** | Clicking `7D`/`30D`/`90D` fetches `/api/performance/?days=...`, redraws `#perfChart` comparing normalized `pct_change` across up to 3 comparison pairs, and updates `&perf_days=...` in the URL. | `dashboard/lakehouse/templates/lakehouse/analytics.html:38-50`, `dashboard/lakehouse/templates/lakehouse/analytics.html:283-332` | `dashboard/lakehouse/views.py:221-223`, `dashboard/lakehouse/views.py:233-235` (SSR), `dashboard/lakehouse/views.py:393-413` (`performance_api`) | `repository.get_multi_pair_candle_rows(..., limit_days=perf_days)` on `analytics.stg_candles` (`Box 10`, `Arrow O`) |
| **`Daily Volume Ingest History` (`Avg Official`, `Avg Stream`, `#ingestCompareChart`)** | Server-renders 30-day arithmetic means (`avg_official`, `avg_stream`) and a grouped bar chart contrasting `my_volume` (Postgres stream) against `official_volume` (Coinbase batch candle). | `dashboard/lakehouse/templates/lakehouse/analytics.html:52-64`, `dashboard/lakehouse/templates/lakehouse/analytics.html:334-363` | `dashboard/lakehouse/views.py:236`, `dashboard/lakehouse/views.py:240-250` (`recon_desc`), `services.get_reconciliation` | `repository.get_reconciliation_rows(pair, limit=30)` on `analytics.reconciliation` (`Box 11`, `Arrow O`) |

---

## Screen 4: Pipeline & QA (`/pipeline/` — `assets/screens/04-pipeline-qa.png`)

![Pipeline and QA Tab Screenshot](assets/screens/04-pipeline-qa.png)

### What We Observed on Screen

- **Page title & URL:** `Pipeline & QA · Crypto Lakehouse` at `http://127.0.0.1:8000/pipeline/?pair=BTC-USD&quote=ALL&currency=USD`.
- **Top 4 KPI cards:**
  1. `raw_trades · Postgres`: **`76,433`** with green **`LIVE`** badge
  2. `raw_candles · Batch`: **`8,400`**
  3. `fact_trades · dbt Mart`: **`5,990`**
  4. `Reconciliation Health`: **`0.0% OK`** with breakdown **`0 OK · 12 Divergent · 3201 No Stream`**
- **Left card (`Stream vs Official Candles Reconciliation`):** Shows the latest 25 rows from `analytics.reconciliation` (`Day (UTC)`, `Pair`, `Stream Volume`, `Official Volume`, `Diff`, `Status`). Notice `2026-12-02` shows partial intraday stream capture (`-98.93%` to `-99.90%` -> **`DIVERGENT`**), while historical backfill days (`2026-12-01` downward) show `—` and **`NO_STREAM_DATA`** because the stream was not running across 350 historical days.
- **Right card (`JSON API & Admin Access`, `#api-access`):** Clickable directory of 6 JSON endpoints (carrying active `?pair=...&quote=...&currency=...`), `/metrics/` (`PROM`), and dark CTA button **`Open Django Admin ↗`**.

### Pipeline & QA Element-to-Code Lookup

| UI Element | What It Does | Component (`file:line`) | Handler / API (`file:line`) | Data Source (Box / Arrow) |
|---|---|---|---|---|
| **KPI Card 1 (`raw_trades · Postgres`)** | Displays total rows in Bronze trade stream table formatted with `fmt_int`. | `dashboard/lakehouse/templates/lakehouse/pipeline.html:8-14`, `dashboard/lakehouse/templatetags/lakehouse_extras.py:30-34` | `dashboard/lakehouse/views.py:270` -> `_base_context` -> `repository.get_pipeline_status` | `safe_count("public.raw_trades")` (`Box 9`, `Arrow N`) |
| **KPI Card 2 (`raw_candles · Batch`)** | Displays total rows in Bronze historical candles table (9 pairs × ~350+ days). | `dashboard/lakehouse/templates/lakehouse/pipeline.html:15-21` | `dashboard/lakehouse/repository.py:61` (`safe_count`) | `safe_count("public.raw_candles")` (`Box 9`, `Arrow N`) |
| **KPI Card 3 (`fact_trades · dbt Mart`)** | Displays total deduplicated, cleaned rows in the Gold trades fact table built by dbt. | `dashboard/lakehouse/templates/lakehouse/pipeline.html:22-28` | `dashboard/lakehouse/repository.py:62` (`safe_count`) | `safe_count("analytics.fact_trades")` (`Box 11`, `Arrow O`) |
| **KPI Card 4 (`Reconciliation Health`)** | Displays `ok_pct` (`OK / (OK + DIVERGENT) * 100`) plus exact status totals (`OK`, `DIVERGENT`, `NO_STREAM_DATA`). | `dashboard/lakehouse/templates/lakehouse/pipeline.html:29-37` | `dashboard/lakehouse/views.py:273`, `dashboard/lakehouse/services.py:131-142` (`get_reconciliation_health`) | `repository.get_reconciliation_health_counts()` (`GROUP BY status` on `analytics.reconciliation`, `Box 11`, `Arrow O`) |
| **`Stream vs Official Candles Reconciliation` table** | Renders latest `25` rows across all pairs ordered by `day DESC, product_id ASC`; computes `diff_pct = ((my_volume - official_volume) / official_volume) * 100` in Python service layer. | `dashboard/lakehouse/templates/lakehouse/pipeline.html:41-76`, `dashboard/lakehouse/templatetags/lakehouse_extras.py:38-54` | `dashboard/lakehouse/views.py:272`, `dashboard/lakehouse/services.py:117-128` (`get_reconciliation`) | `repository.get_reconciliation_rows(None, limit=25)` on `analytics.reconciliation` (`Box 11`, `Arrow O`) |
| **JSON API & PROM link list (`#api-access`)** | Renders 7 direct GET links (`/api/health/`, `/api/live/...`, `/api/overview/...`, `/api/ohlc/...`, `/api/candles/...`, `/api/reconciliation/...`, `/metrics/`) with format pill (`JSON` or `PROM`). | `dashboard/lakehouse/templates/lakehouse/pipeline.html:78-89` | `dashboard/lakehouse/views.py:290-307` (`api_endpoints` context list), `dashboard/lakehouse/urls.py:12-22` | Mix of `Boxes 2, 9, 10, 11` per endpoint |
| **`Open Django Admin ↗` CTA button** | Navigates to `/admin/`. | `dashboard/lakehouse/templates/lakehouse/pipeline.html:90-92` | `dashboard/config/urls.py:5` | `django.contrib.admin` (`Box 13`) |

---

## Screen 5: Telemetry & Admin Endpoints (`/metrics/` & `/admin/`)

### Prometheus Exposition Endpoint (`assets/screens/05-prometheus-metrics.png`)

![Prometheus Metrics Endpoint Screenshot](assets/screens/05-prometheus-metrics.png)

### Django Admin Gate (`assets/screens/06-admin-login.png`)

![Django Admin Login Screen Screenshot](assets/screens/06-admin-login.png)

| Endpoint / Element | What We Observed | Template / Admin Config (`file:line`) | Handler (`file:line`) | Data Source (Box / Arrow) |
|---|---|---|---|---|
| **`GET /metrics/` (Prometheus Text Exposition)** | Returns HTTP `200` (`text/plain; version=0.0.4; charset=utf-8`) with 6 `gauge` metrics: `lakehouse_db_up 1`, `lakehouse_raw_trades_total 76433`, `lakehouse_raw_candles_total 8400`, `lakehouse_fact_trades_total 5990`, `lakehouse_reconciliation_ok_ratio 0.0000`, and `lakehouse_reconciliation_total{status="OK"\|"DIVERGENT"\|"NO_STREAM_DATA"}`. | Built-in plain-text response (no HTML template) | `dashboard/lakehouse/urls.py:22` -> `dashboard/lakehouse/views.py:454-459` -> `dashboard/lakehouse/services.py:398-432` (`get_prometheus_metrics`) | `Box 15` scrapes `Box 13` along **Arrow `T`**; pulls from `public.raw_*` (`Arrow N`) and `analytics.*` (`Arrow O`) |
| **`GET /admin/` -> `/admin/login/?next=/admin/`** | Redirects unauthenticated browsers to Django's dark-themed `Django administration` login gate (`Username:`, `Password:`, `Log in`). | Built-in Django admin template (`django.contrib.admin`, `dashboard/config/settings.py:25`) | `dashboard/config/urls.py:5`, `dashboard/lakehouse/admin.py:6-46` | Registers `DimPairAdmin` (`analytics.dim_pair`) and `FactTradeAdmin` (`analytics.fact_trades`) via unmanaged models (`dashboard/lakehouse/models.py:4-50`, `Box 11`) |
| **Read-Only Warehouse Protection in Admin** | After sign-in, staff users can inspect and search `DimPair` and `FactTrade` (`list_filter`, `search_fields`), while `Add`, `Change`, and `Delete` are disabled (`return False`) so UI users cannot corrupt dbt-managed tables. | N/A (Django Admin framework UI) | `dashboard/lakehouse/admin.py:6-20` (`ReadOnlyWarehouseAdmin`) | Protects dbt Gold tables (`Box 11`) from manual writes (`[From commits/docs: admin.py:7]`) |

---

## Complete Route & JSON API Directory (`urls.py`)

In addition to the tabs and buttons clicked in the UI, `dashboard/lakehouse/urls.py:7-22` exposes **10 API routes** and **1 metrics route**. Not every API route is called by the current template JavaScript (`overview.html`, `live.html`, `analytics.html` call `/api/live/`, `/api/ohlc/`, `/api/candles/`, and `/api/performance/`); the remaining JSON routes (`pairs`, `currencies`, `overview`, `reconciliation`, `daily-volume`) are provided for programmatic consumers, health checks, or future frontend widgets `[Inferred from template JS and urls.py]`.

| URL Path | HTTP Name | View Function (`file:line`) | Used By UI JS / Screen? | Data Source (Box / Arrow) |
|---|---|---|---|---|
| `/` | `overview` | `dashboard/lakehouse/views.py:124-168` (`overview_view`) | Primary Tab 1 HTML | `Boxes 2, 9, 10, 11` |
| `/live/` | `live` | `dashboard/lakehouse/views.py:171-207` (`live_view`) | Primary Tab 2 HTML | `Boxes 2, 9, 10, 11` |
| `/analytics/` | `analytics` | `dashboard/lakehouse/views.py:210-265` (`analytics_view`) | Primary Tab 3 HTML | `Boxes 10, 11` |
| `/pipeline/` | `pipeline` | `dashboard/lakehouse/views.py:268-310` (`pipeline_view`) | Primary Tab 4 HTML | `Boxes 9, 11` |
| `/api/health/` | `health_api` | `dashboard/lakehouse/views.py:313-316` (`health_api`) | Linked in Pipeline `#api-access`; returns `200` or `503` for readiness probes | `repository.get_pipeline_status` (`Arrows N, O`) |
| `/api/live/` | `live_api` | `dashboard/lakehouse/views.py:437-451` (`live_api`) | **Polled live** every `3s` by `Overview` (`dashboard/lakehouse/templates/lakehouse/overview.html:197`) and `2s`/`5s`/`10s` by `Live Stream` (`dashboard/lakehouse/templates/lakehouse/live.html:156`) | `Box 9` (`Arrow N`) & `Box 2` (`Arrow P`) |
| `/api/ohlc/` | `ohlc_api` | `dashboard/lakehouse/views.py:361-373` (`ohlc_api`) | **Fetched live** when clicking `Hourly OHLC` (`dashboard/lakehouse/templates/lakehouse/analytics.html:245`) | `analytics.agg_hourly_ohlc` (`Box 11`, `Arrow O`) |
| `/api/candles/` | `candles_api` | `dashboard/lakehouse/views.py:376-390` (`candles_api`) | **Fetched live** when clicking `1W`/`1M`/`1Y`/`ALL` or toggling off Hourly (`dashboard/lakehouse/templates/lakehouse/analytics.html:246`) | `analytics.stg_candles` (`Box 10`, `Arrow O`) |
| `/api/performance/` | `performance_api` | `dashboard/lakehouse/views.py:393-413` (`performance_api`) | **Fetched live** when clicking `7D`/`30D`/`90D` (`dashboard/lakehouse/templates/lakehouse/analytics.html:322`) | `analytics.stg_candles` (`Box 10`, `Arrow O`) |
| `/api/pairs/` | `pairs_api` | `dashboard/lakehouse/views.py:319-325` (`pairs_api`) | Programmatic JSON discovery only *(not called by template JS)* | `analytics.dim_pair` fallback (`Box 11`, `Arrow O`) |
| `/api/currencies/` | `currencies_api` | `dashboard/lakehouse/views.py:328-340` (`currencies_api`) | Programmatic JSON FX lookup only *(not called by template JS)* | Coinbase FX API (`Box 2`, `Arrow P`) |
| `/api/overview/` | `overview_api` | `dashboard/lakehouse/views.py:343-358` (`overview_api`) | Linked in `#api-access` (`pipeline.html`); programmatic market summary | `Boxes 10, 11` (`Arrow O`) & `Box 2` (`Arrow P`) |
| `/api/reconciliation/` | `reconciliation_api` | `dashboard/lakehouse/views.py:416-419` (`reconciliation_api`) | Linked in `#api-access` (`pipeline.html`); programmatic per-pair QA JSON | `analytics.reconciliation` (`Box 11`, `Arrow O`) |
| `/api/daily-volume/` | `daily_volume_api` | `dashboard/lakehouse/views.py:422-434` (`daily_volume_api`) | Programmatic daily volume JSON *(not called by template JS)* | `analytics.agg_daily_volume` (`Box 11`, `Arrow O`) |
| `/metrics/` | `metrics` | `dashboard/lakehouse/views.py:454-459` (`metrics_view`) | Linked in `#api-access`; scraped by Prometheus (`Box 15`) | `Boxes 9, 11` (`Arrows N, O, T`) |

---

## New Terms Introduced in Stage 4

| Term | Plain-English Definition | Analogous Picture | Where Used in This Repo |
|---|---|---|---|
| **Custom Template Filter (`@register.filter`)** | A small Python formatting helper invoked with a pipe (`\|`) inside Django HTML templates (`{{ price\|fmt_price }}`). | Like an Excel cell format rule applied right before displaying a number. | `dashboard/lakehouse/templatetags/lakehouse_extras.py:19-67` |
| **`json_script` Template Tag** | Built-in Django tag that safely encodes a Python dictionary into a `<script type="application/json">` tag so browser JS can read it without XSS escaping bugs. | A sealed data envelope taped inside the HTML page for JavaScript to open on startup. | `dashboard/lakehouse/templates/lakehouse/overview.html:124`, `dashboard/lakehouse/templates/lakehouse/live.html:83`, `dashboard/lakehouse/templates/lakehouse/analytics.html:70-73` |
| **`AbortController`** | Standard browser API that cancels an older in-flight `fetch()` request if the user clicks fast or a new poll tick fires before the old one finished. | Hanging up an unanswered phone call before dialing again so answers don't arrive out of order. | `dashboard/lakehouse/templates/lakehouse/overview.html:195-199`, `dashboard/lakehouse/templates/lakehouse/live.html:154-158` |
| **Chart.js Plugin (`afterDatasetsDraw`)** | A hook object passed to `new Chart(...)` that draws custom canvas shapes (like candlestick high/low wicks) after Chart.js draws bars. | Sketching fine ink error bars on top of a printed bar chart before framing it. | `dashboard/lakehouse/templates/lakehouse/analytics.html:116-143` (`wickPlugin`) |
| **`history.replaceState()`** | Browser API that rewrites query parameters (`?zoom=1W&hourly=1`) in the address bar cleanly without reloading the page. | Updating the page bookmark URL in place while you turn controls on the same screen. | `dashboard/lakehouse/templates/lakehouse/analytics.html:221` (`syncUrlParams`) |
| **Unmanaged Django Model (`managed = False`)** | A Django ORM class pointing to a database table created externally (by dbt here), telling Django *not* to create or migrate its schema. | A read-only library catalog index card for books curated by another department. | `dashboard/lakehouse/models.py:14`, `dashboard/lakehouse/models.py:42` |
| **Prometheus Text Exposition (`# HELP` / `# TYPE`)** | Plain-text HTTP response format listing metric docs, metric type (`gauge`), labels, and values separated by newlines for monitoring scrapers. | A machine-readable scoreboard posted at `/metrics/` every scrape interval. | `dashboard/lakehouse/services.py:398-432`, `dashboard/lakehouse/views.py:454-459` |

---

**STOPPED AT STAGE 4:** Reply **`next`** to proceed to **Stage 5: Core Code Walkthrough** (line-by-line deep dive across the 14 core project files).
