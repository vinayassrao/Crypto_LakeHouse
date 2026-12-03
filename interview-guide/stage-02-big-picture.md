# Stage 2 — The Big Picture

Now that you know what every tool does individually (Stage 1) and the verified map of boxes `1`–`15` and arrows `A`–`T` (Stage 1.5), this stage pulls back to show how the whole system fits together and traces one real user click through every single hop.

---

## 1. Plain-English Summary (For a Non-Engineer)

Think of **Crypto Market Data Lakehouse** as a digital financial newsroom paired with an automatic fact-checker. One desk sits on an open phone line with Coinbase writing down every single crypto trade the second it happens (**Boxes `1`–`5`**), while a second desk calls once a day to collect Coinbase's official daily summary totals (**Boxes `2`, `6`, `8`**). Both records go into a shared warehouse vault (**Box `9`**), where automated cleaning scripts (**Boxes `10`–`12`**) strip out duplicate entries, build hourly price charts, and compare our live tally against the exchange's official tally to flag missing data. Finally, a web storefront (**Boxes `13`–`14`**) turns those cleaned numbers into interactive live price tickers, candlestick charts, and multi-currency views (`USD`, `EUR`, `GBP`, `INR`, `JPY`), while monitoring tools (**Box `15`**) watch system health automatically.

---

## 2. The 60-Second Spoken Interview Pitch

> "I built **Crypto Market Data Lakehouse**—an end-to-end hybrid streaming and batch data platform around public Coinbase market data using **Kafka, PostgreSQL, Airflow, dbt, Docker, and Django**.
>
> On the real-time side (**Boxes `1`–`5`**), a multi-threaded Python WebSocket producer with sequence-gap detection streams live trades into Kafka (`trades.raw`) and a batched consumer lands them into PostgreSQL Bronze tables (**Box `9`**). On the batch side (**Boxes `2`, `6`, `8`**), a custom Dockerized Airflow instance pulls 350 days of official daily candles (`execute_values`) and chains directly into a `dbt` DAG (`dbt run` then `dbt test`) across Bronze, Silver deduplication views (`ROW_NUMBER`), and indexed Gold marts (**Boxes `10`–`12`**)—including a reconciliation model that audits live streaming completeness against official exchange candles.
>
> For serving (**Boxes `13`–`15`**), a layered Django web app running under Gunicorn and WhiteNoise powers 4 interactive Chart.js tabs, 10 JSON APIs with live USD-pivot currency conversion, Coinbase spot fallback when the stream is quiet, and a `/metrics/` Prometheus endpoint—backed by Ruff and unit/SQLite CI checks on GitHub Actions."

---

## 3. End-to-End Trace of One Real User Action

**Scenario:** You are on the **Analytics & OHLC** page (`BTC-USD`, `FX Display = INR`) and click the **`1W`** zoom button (`7 days`) on the historical candlestick card. Every box and arrow references the approved Stage 1.5 architecture diagram ([`02-architecture-components.png`](assets/diagrams/02-architecture-components.png)).

![Analytics 1W Zoom Sequence Diagram](assets/diagrams/04b-seq-analytics-ajax.png)

*(Canonical Stage 3 sequence diagram `04b`: `assets/diagrams/04b-seq-analytics-ajax.mmd/.png`)*

> **Simple Explanation (Explain Like I'm 10):** Think of ordering a currency change at a restaurant without standing up from your table. When you tap **`1W`** (`1`), JavaScript sends a silent background runner (`2`) instead of reloading the whole screen. Django checks a **5-minute currency exchange-rate sticky note** (`4–5`, calling Coinbase only if expired), pulls the last `7` cleaned daily candles (`6–7`), reverses them into calendar order + multiplies USD prices into Rupees (`8`), and mails JSON back (`9`) so Chart.js updates just the candlestick chart and browser URL silently (`10–11`).

**Detailed Explanation (Step-by-Step):**
1. **Button Event & Async Fetch (Steps `1–3`):** Clicking `1W` (`data-days="7"`) inside `dashboard/lakehouse/templates/lakehouse/analytics.html:261-272` invokes `refreshCandlesCard(7)`, firing `GET /api/candles/?pair=BTC-USD&days=7&currency=INR` over **Arrow `Q`** without page reload. `views.candles_api` (`dashboard/lakehouse/views.py:376-390`) validates `pair` and clamps `days` (`1..365`) via `_parse_int_param`.
2. **Thread-Safe 300s FX Lookup & Silver Query (Steps `4–7`):** `currency.get_fx_rates()` (`dashboard/lakehouse/currency.py:115-144`) checks cached rates under `_FX_LOCK` (`_FX_TTL_SECONDS = 300`); on cache expiry, it performs `requests.get("/v2/exchange-rates?currency=USD")` **outside `_FX_LOCK`** (**Arrow `P`**, Steps `4–5`). Next, `repository.get_candle_rows()` (`dashboard/lakehouse/repository.py:138-154`) queries `analytics.stg_candles` (**Box `10`**) using parameterized `ORDER BY day DESC LIMIT %s` (Steps `6–7`).
3. **Transform, Return & Canvas Redraw (Steps `8–11`):** `services.get_historical_candles()` (`dashboard/lakehouse/services.py:145-161`) reverses rows chronologically and converts OHLC + volume via `(amt / from_rate) * to_rate` before returning JSON `200 OK` (`Steps 8–9`). Client JS computes `8%` wick headroom (`computeCandleBounds(0.08)`), calls `candleChart.update()`, clips high/low wicks via `wickPlugin` (`dashboard/lakehouse/templates/lakehouse/analytics.html:116-143`), and updates `?zoom=1W` via `history.replaceState()` (`Steps 10–11`).

### Step-by-Step Hop Walkthrough

1. **Click in the UI — `[Box 14] Browser UI + Chart.js` (`dashboard/lakehouse/templates/lakehouse/analytics.html:14-16`)**
   - You click the `1W` segmented control button inside `#zoomControls`:
     ```html
     <button type="button" class="seg-btn {% if zoom == '1W' %}active{% endif %}" data-zoom="1W" data-days="7">1W</button>
     ```
2. **Client-Side JS Handler — `[Box 14] Browser UI + Chart.js` (`dashboard/lakehouse/templates/lakehouse/analytics.html:261-272`)**
   - The click listener swaps the `.active` CSS class onto `1W`, updates `currentZoom = "1W"`, resets `useHourly = false`, and calls `refreshCandlesCard(Number(btn.dataset.days || 30))` with `days = 7`.
   - Crucially, it does **not** submit a form or reload the whole browser tab—so the sibling *Multi-Pair Normalized Performance* and *Daily Volume Ingest History* charts stay untouched cleanly.
3. **AJAX HTTP Request Across Arrow `Q` — `[Box 14]` ──`Q`──▶ `[Box 13]` (`dashboard/lakehouse/templates/lakehouse/analytics.html:243-247`)**
   - `refreshCandlesCard(7)` builds the API URL with URL-encoded filter state and fires an asynchronous `fetch()`:
     ```javascript
     const endpoint = useHourly
       ? `/api/ohlc/?pair=${encodeURIComponent(pairId)}&currency=${encodeURIComponent(displayCurrency)}`
       : `/api/candles/?pair=${encodeURIComponent(pairId)}&days=${encodeURIComponent(days)}&currency=${encodeURIComponent(displayCurrency)}`;
     const res = await fetch(endpoint);
     ```
   - Concrete request sent: `GET /api/candles/?pair=BTC-USD&days=7&currency=INR`.
4. **URL Routing Inside `[Box 13] Django + Gunicorn + WhiteNoise` (`dashboard/config/urls.py:6`, `dashboard/lakehouse/urls.py:17`)**
   - Root URLconf (`dashboard/config/urls.py:6`) delegates `""` to `lakehouse.urls`.
   - `dashboard/lakehouse/urls.py:17` matches `"api/candles/"` and invokes `views.candles_api`.
5. **View Input Parsing & FX Cache Lookup Across Arrow `P` — `[Box 13]` ◀──`P`── `[Box 2]` (`dashboard/lakehouse/views.py:376-390`, `dashboard/lakehouse/views.py:43-49`, `dashboard/lakehouse/currency.py:115-144`)**
   - `candles_api(request)` (`dashboard/lakehouse/views.py:376-390`) validates `"BTC-USD"` (`_selected_pair`, `dashboard/lakehouse/views.py:7-14`) and clamps `days=7` safely between `1` and `365` (`_parse_int_param`, `dashboard/lakehouse/views.py:31-40`).
   - `_resolve_display_fx(request)` (`dashboard/lakehouse/views.py:43-49`) calls `services.get_fx_rates()` -> `currency.get_fx_rates()` (`dashboard/lakehouse/currency.py:115-144`). Under thread lock `_FX_LOCK` (`dashboard/lakehouse/currency.py:42`), it reuses cached USD exchange rates if fetched within the last 300 seconds (`_FX_TTL_SECONDS = 300`, `dashboard/lakehouse/currency.py:44`); otherwise Arrow `P` pulls `GET https://api.coinbase.com/v2/exchange-rates?currency=USD` (`dashboard/lakehouse/currency.py:127-130`) and parses `INR`, `EUR`, `GBP`, and `JPY` per USD.
6. **Service Orchestration & Currency Math — `[Box 13] Django` (`dashboard/lakehouse/services.py:145-161`, `dashboard/lakehouse/currency.py:97-112`)**
   - `views.candles_api` calls `services.get_historical_candles("BTC-USD", days=7, display_currency="INR", fx_rates=fx_rates)` (`dashboard/lakehouse/views.py:386-388`).
   - `dashboard/lakehouse/services.py:152-154` extracts source currency `"USD"` via `pair_quote_currency("BTC-USD")` and calls `repository.get_candle_rows("BTC-USD", limit=7)`.
7. **Database Query Across Arrows `O` / `K` — `[Box 13]` ──▶ `[Box 10] dbt Silver` / `[Box 9] Postgres Bronze` (`dashboard/lakehouse/repository.py:19-24`, `dashboard/lakehouse/repository.py:138-154`, `dbt/models/staging/stg_candles.sql:4-22`)**
   - Note architectural detail: while analytics cards mostly query Gold tables (Box `11` via Arrow `O`), `get_candle_rows()` queries the deduplicated Silver view **`analytics.stg_candles` (Box `10`)** directly with parameterized `%s` placeholders:
     ```python
     SELECT day, open, high, low, close, volume
     FROM analytics.stg_candles
     WHERE product_id = %s
     ORDER BY day DESC
     LIMIT %s
     ```
   - Inside PostgreSQL, `stg_candles` (`dbt/models/staging/stg_candles.sql:4-22`) reads `public.raw_candles` (**Box `9`** via Arrow `K`), uses `idx_raw_candles_product_time (product_id, candle_time DESC)` (`airflow/dags/daily_candles_dag.py:36-37`), deduplicates repeated daily fetches with `ROW_NUMBER() OVER (partition by product_id, cast(candle_time as date) order by ingested_at desc)`, and filters `volume >= 0`.
   - `dashboard/lakehouse/repository.py:151` reverses the 7 newest rows back into ascending date order (`oldest -> newest`).
8. **Back Through Services & JSON Response Across Arrow `Q` — `[Box 13]` ──`Q`──▶ `[Box 14]` (`dashboard/lakehouse/services.py:155-161`, `dashboard/lakehouse/currency.py:97-112`, `dashboard/lakehouse/views.py:380-389`)**
   - `services.get_historical_candles()` serializes `day` cleanly (`_serialize_iso`) and converts `open`, `high`, `low`, `close` into `INR` using `(amount / from_rate) * to_rate` (`dashboard/lakehouse/currency.py:112`).
   - `views.candles_api()` returns HTTP `200 OK` JSON (`JsonResponse({"pair": pair, "display_currency": display_currency, "days": days, "candles": ...})`).
9. **Chart Re-Render in Browser — `[Box 14] Browser UI + Chart.js` (`dashboard/lakehouse/templates/lakehouse/analytics.html:249-259`, `dashboard/lakehouse/templates/lakehouse/analytics.html:224-241`, `dashboard/lakehouse/templates/lakehouse/analytics.html:103-143`, `dashboard/lakehouse/templates/lakehouse/analytics.html:213-222`)**
   - `refreshCandlesCard()` transforms `payload.candles` via `toSeries()` (`dashboard/lakehouse/templates/lakehouse/analytics.html:86-97`) and calls `applyCandleSeries()` (`dashboard/lakehouse/templates/lakehouse/analytics.html:224-241`).
   - `computeCandleBounds(series)` (`dashboard/lakehouse/templates/lakehouse/analytics.html:103-114`) computes `min(low)` and `max(high)` with `8%` padding (`pad = span * 0.08`) so high-low wicks stay inside gridlines cleanly.
   - `candleChart.update()` and `candleVolChart.update()` animate the 7 bars in place; `wickPlugin` (`dashboard/lakehouse/templates/lakehouse/analytics.html:116-143`) clips drawing to `chartArea` (`ctx.clip()`) and strokes green (`#7c967a`) or terracotta (`#c46e42`) wicks vertically through each candle body.
   - Finally, `syncUrlParams()` (`dashboard/lakehouse/templates/lakehouse/analytics.html:213-222`) updates `?zoom=1W` in the address bar via `window.history.replaceState` so refreshing the browser keeps your exact `1W` view!

---

## 4. Terms Introduced in Stage 2 (Added to Master Glossary)

- **History API (`replaceState`):** Browser JavaScript function (`window.history.replaceState`) that updates query parameters in the address bar without reloading the page (`dashboard/lakehouse/templates/lakehouse/analytics.html:221`).
- **Parameterized Query (`%s`):** Passing SQL filter values separately from the SQL template string (`fetch_dicts(sql, params)`) so PostgreSQL safely treats inputs strictly as values, never executable SQL (`dashboard/lakehouse/repository.py:19-24`).
