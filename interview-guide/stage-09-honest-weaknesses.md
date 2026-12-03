# Stage 9: Honest Weaknesses, Shortcuts & Security/Scalability Gaps

> **How to use this chapter:** Nothing separates a junior engineer from a senior engineer in an interview faster than calmly naming your own system's flaws *before* the interviewer exposes them. Every item below was verified directly from the repository (`[From commits/docs]` or `[Inferred]`) across **Stage 1.5 Boxes `1`–`15`** and paired with a concrete fix and a crisp 20-second interview framing.

---

## Summary Audit Matrix (16 Real Gaps Verified in Current Code)

| ID | Category | Gap Summary | Severity | Location (`file:line`) | Concrete Fix |
|---|---|---|---|---|---|
| **W1** | Security | Unauthenticated & unthrottled JSON APIs + `/metrics/` | **High** | `dashboard/lakehouse/urls.py:12-22`, `dashboard/lakehouse/views.py:313-459` | Add token/basic auth + DRF/Nginx rate limiting |
| **W2** | Security | Public hardcoded dev `SECRET_KEY` / DB / Airflow passwords | **High** | `dashboard/config/settings.py:11-14`, `docker-compose.yml:25-27`, `docker-compose.yml:40-42`, `docker-compose.yml:80-82`, `docker-compose.yml:100-103` | Fail boot if `DEBUG=false` uses default key; inject Vault/Secrets Manager |
| **W3** | Security | Raw Postgres exception message rendered into public HTML banner | **Medium** | `dashboard/lakehouse/templates/lakehouse/base.html:344`, `dashboard/lakehouse/repository.py:44-47` | Gate `({{ status.error }})` behind `{% if debug %}` / logs only |
| **W4** | Security | Docker `DJANGO_DEBUG=false` enforces `Secure` cookies over HTTP `:8000` | **Medium** | `dashboard/config/settings.py:103-107`, `docker-compose.yml:104` | Put TLS proxy (Caddy/Nginx) in front or set `DJANGO_COOKIE_SECURE=false` locally |
| **W5** | Streaming | Uncaught `KafkaError` inside `producer.py` `on_message` callback | **High** | `ingestion/producer.py:107`, `ingestion/producer.py:131-134` | Catch `KafkaError` explicitly, log metric/backoff instead of breaking WS loop |
| **W6** | Streaming | Consumer `enable_auto_commit=True` + row-by-row inserts | **Medium** | `ingestion/consumer.py:60-68`, `ingestion/consumer.py:89-93`, `ingestion/settings.py:33`, `CORRECTIONS.md:131-132` | Disable auto-commit, commit offset *after* DB `commit()`, add timed batch flush |
| **W7** | Infra | `kafka` lacks persistent named volume & ingestion runs manually | **Medium** | `docker-compose.yml:2-16`, `docker-compose.yml:107-109`, `README.md:91-95` | Mount `/var/lib/kafka/data` volume; run containerized producer/consumer workers |
| **W8** | Financial Data | `trade_value_usd` / `total_value_usd` stores EUR/GBP values verbatim | **High** | `dbt/models/marts/fact_trades.sql:17-18`, `dbt/models/marts/agg_daily_volume.sql:6-7` | Remove `_usd` alias unless converted via daily FX seed, keep `notional_value` |
| **W9** | Financial Data | Today's spot FX rate applied retroactively to 350 historical days | **Medium** | `dashboard/lakehouse/currency.py:115-144`, `dashboard/lakehouse/services.py:145-161` | Ingest historical daily FX table (`stg_fx_rates`) and join on `(quote_currency, day)` |
| **W10** | Financial Data | `DOUBLE PRECISION` float columns instead of fixed-point `NUMERIC` | **Low** | `ingestion/consumer.py:24-25`, `airflow/dags/daily_candles_dag.py:29-33` | Switch money columns to `NUMERIC(20, 8)` / `Decimal` for exact accounting |
| **W11** | Scale / SQL | Full-table dbt rebuilds, exact `COUNT(*)` scans, tie-risk `array_agg` | **Medium** | `dbt/dbt_project.yml:13-14`, `dashboard/lakehouse/repository.py:33`, `dbt/models/marts/agg_hourly_ohlc.sql:14`, `dbt/models/marts/agg_hourly_ohlc.sql:17` | Incremental dbt marts + `n_live_tup` / cached counters + `trade_id` tiebreaker |
| **W12** | Data Quality | Empty `quality/expectations/`, missing composite/OHLC tests, `50%` gap threshold | **Medium** | `quality/expectations/.gitkeep`, `dbt/models/schema.yml:1-46`, `dbt/models/marts/reconciliation.sql:29`, `dbt/models/marts/reconciliation.sql:33` | Add singular OHLC & combo tests, `dbt source freshness` DAG task, `lag_seconds` metric |
| **W13** | Data Quality | Non-atomic `dbt run >> dbt test` exposes failed marts (`NO_WAP`) | **Low** | `airflow/dags/dbt_run_dag.py:21-29` | Use staging schema + atomic view/table swap (Write-Audit-Publish) |
| **W14** | Backend / UI | Per-worker `_FX_CACHE` duplication, external JS CDN, Hero vs Table & static Live rows | **Low** | `dashboard/Dockerfile:18`, `dashboard/lakehouse/templates/lakehouse/base.html:9`, `dashboard/lakehouse/templates/lakehouse/live.html:64-75` | Move FX cache to Redis; vendor Chart.js; append live rows via JS / clear labels |
| **W15** | UX | Filter submit drops `zoom`/`hourly`; fixed 3-line comparison without pair picker | **Low** | `dashboard/lakehouse/templates/lakehouse/base.html:304`, `dashboard/lakehouse/views.py:64-72` | Carry hidden `<input>` state across tabs or fetch SPA-style; add multi-pair selector |
| **W16** | Testing / CI | Mocked SQLite CI never runs real Postgres SQL, dbt, or JS/browser E2E | **High** | `.github/workflows/ci.yml:20-26`, `dashboard/lakehouse/tests.py:88-402` | Add `services: postgres` job in CI running `dbt test` + `repository.py` SQL tests |

---

## Section A: Security & Configuration Gaps (`W1`–`W4`)

### `W1` — Unauthenticated & Un-Rate-Limited Public APIs and `/metrics/` (`High`)

- **What happens today:** Every JSON route (`/api/health/`, `/api/live/`, `/api/candles/`, `/api/overview/`, `/api/reconciliation/`) and Prometheus `/metrics/` in `dashboard/lakehouse/urls.py:12-22` is wide open without authentication, CORS allowlists, or throttling. Anyone reaching `:8000` can trigger repeated `SELECT COUNT(*)` queries against Postgres (`dashboard/lakehouse/repository.py:33`) and outbound HTTPS requests to Coinbase (`dashboard/lakehouse/market_feed.py:15-18`).
- **Why it exists:** Portfolio & local demonstration scope assumes trusted local localhost/LAN execution `[Inferred from docker-compose.yml:95,105]`.
- **Concrete fix:** Put Nginx / reverse proxy IP allowlists + rate limits (`limit_req_zone`) in front of `/api/*`, keep `/metrics/` bound strictly to an internal Docker metrics network or bearer token (`README.md:156`).
- **Interview framing (20s):** *"All JSON routes and `/metrics/` are currently unauthenticated read-only endpoints suited for local dev; before public deployment I'd gate `/metrics/` on an internal network and put Nginx rate limiting plus API token auth in front of `/api/*`."*

### `W2` — Committed Default Credentials & Fallback `SECRET_KEY` (`High`)

- **What happens today:** `.env` is safely gitignored (`.gitignore:1`), **yet** fallback literals exist cleanly in repo files: `"dev-only-crypto-lakehouse-secret-key"` (`dashboard/config/settings.py:13`), `"change-me-in-production"` (`docker-compose.yml:103`), `"lake"` / `"lakepass"` (`ingestion/db.py:16-17`, `dbt/profiles.yml:8-9`), and fixed Airflow user `"airflow"` / `"airflow"` (`docker-compose.yml:80`). If someone sets `DJANGO_DEBUG=false` in cloud hosting without setting `DJANGO_SECRET_KEY`, Django boots cleanly with a compromised key!
- **Why it exists:** Enables "clone -> `docker compose up`" zero-friction local onboarding (`docs/USER_GUIDE.md:54-64`).
- **Concrete fix:** Raise `ImproperlyConfigured` inside `dashboard/config/settings.py` whenever `not DEBUG and SECRET_KEY.startswith(("dev-only", "change-me"))`, and pull production secrets from Vault / AWS Secrets Manager (`README.md:156`).

### `W3` — Raw Postgres Exception Strings Exposed in HTML Alert Banner (`Medium`)

- **What happens today:** When `not status.db_connected`, `dashboard/lakehouse/templates/lakehouse/base.html:344` renders `<small>({{ status.error }})</small>` directly from `str(exc)` (`dashboard/lakehouse/repository.py:44-47`), which can expose internal hostnames, port numbers, or usernames to end users.
- **Concrete fix:** Log `logger.warning("DB unreachable: %s", exc)` server-side and render `{{ status.error }}` cleanly only when `DEBUG=True` (`django.template.context_processors.debug`).

### `W4` — `DJANGO_DEBUG=false` Cookie Lockout Over Plain HTTP (`Medium`)

- **What happens today:** `docker-compose.yml:104` sets `DJANGO_DEBUG=false` on the `dashboard` container on port `8000` without TLS termination. Because `dashboard/config/settings.py:105-106` enables `SESSION_COOKIE_SECURE = True` and `CSRF_COOKIE_SECURE = True` whenever `not DEBUG` (unless `DJANGO_COOKIE_SECURE=false` is passed), plain HTTP `/admin/` logins fail in strict browsers that reject `Secure` cookies over `http://`.
- **Concrete fix:** Default `DJANGO_COOKIE_SECURE: ${DJANGO_COOKIE_SECURE:-false}` inside local HTTP `docker-compose.yml`, OR terminate HTTPS in Caddy/Nginx sending `X-Forwarded-Proto: https` (`dashboard/config/settings.py:104`).

---

## Section B: Streaming Durability & Infrastructure Gaps (`W5`–`W7`)

### `W5` — `producer.py` WebSocket Callback Can Drop Unexpected `KafkaError` Failures (`High`)

- **What happens today:** Inside `run_worker`, `on_message` (`ingestion/producer.py:126-135`) catches only `except (json.JSONDecodeError, KeyError, TypeError)`. Although `producer.send(topic, data)` (`:107`) buffers asynchronously, if `kafka-python`'s internal metadata lookup or buffer blocks/raises `KafkaTimeoutError` / `KafkaError`, it bypasses `on_message`'s `try/except`, hits `websocket-client`'s `on_error` hook (`:136-138`), and closes/reconnects the Coinbase WebSocket (`:156`) instead of continuing safely!
- **Concrete fix:** Import `from kafka.errors import KafkaError`, wrap `handle_trade_message` (or `producer.send`) cleanly with bounded backoff/retry logging, and register an errback on `producer.send(...).add_errback(...)` to count failed deliveries.

### `W6` — Consumer Auto-Commit Offset Window & Per-Row Latency (`Medium`)

- **What happens today:** `ingestion/consumer.py:60-68` leaves `kafka-python`'s default `enable_auto_commit=True` active while committing Postgres every `BATCH_COMMIT_SIZE` rows (`default=1` in `ingestion/settings.py:33`). As `CORRECTIONS.md:131-132` documents `[From commits/docs]`:
  - Committing Postgres every 1 trade limits maximum sustained write rate due to `fsync` overhead (`:131`).
  - Auto-commit firing on a background timer *between* uncommitted DB rows and a process crash can either duplicate records (safe cleanly because `stg_trades.sql` deduplicates) OR lose uncommitted rows up to one auto-commit interval if offsets commit slightly ahead of `conn.commit()`!
- **Concrete fix:** Set `enable_auto_commit=False`, commit Postgres batch first (`BATCH_COMMIT_SIZE=200` OR `2s` flush timer), and immediately call `consumer.commit()` *after* Postgres commits cleanly — guaranteeing at-least-once zero-loss delivery alongside downstream `stg_trades.sql` deduplication!

### `W7` — Ephemeral Kafka Storage & Manual Ingestion Lifecycle (`Medium`)

- **What happens today:** `docker-compose.yml:107-109` persists `warehouse_data` and `airflow_db_data` in named volumes, yet `kafka` (`:2-16`) has **no persistent volume mount**, so `docker compose down` deletes topic `trades.raw` and consumer offsets! Also, `producer.py` and `consumer.py` require two open host terminals (`README.md:91-95`).
- **Concrete fix:** Mount `kafka_data:/tmp/kraft-combined-logs` (or Kafka broker data dir per image docs) on `kafka`, and add optional Compose `--profile ingest` services (`restart: unless-stopped`) for unattended operation.

---

## Section C: Data Modelling, Financial Math & Quality Gates (`W8`–`W13`)

### `W8` — Legacy `trade_value_usd` / `total_value_usd` Misnomer for EUR/GBP Pairs (`High`)

- **What happens today:** Look at `dbt/models/marts/fact_trades.sql:17-18` and `dbt/models/marts/agg_daily_volume.sql:6-7`:
  ```sql
  t.size * t.price as notional_value,
  t.size * t.price as trade_value_usd,
  ```

  For `BTC-EUR` or `BTC-GBP`, `trade_value_usd` and `total_value_usd` actually store **Euros or British Pounds**, not US Dollars! Meanwhile Django `dashboard/lakehouse/services.py:107-113` works around that cleanly by passing `from_curr = pair_quote_currency(pair)` to `convert_amount()` instead of treating `total_value_usd` as USD!
- **Why it exists:** Leftover schema from the initial USD-only build before multi-currency pairs (`commit a3e48b5`) were introduced `[Inferred]`.
- **Concrete fix:** Drop or accurately populate `trade_value_usd` by joining an `analytics.stg_fx_rates` table in dbt, keeping `notional_value` strictly quote-denominated in SQL marts and Admin (`dashboard/lakehouse/admin.py:42`).

### `W9` — Retroactive Spot FX Conversion on Historical Candles (`Medium`)

- **What happens today:** `dashboard/lakehouse/services.py:145-161` multiplies 350 historical daily candles by **today's** `get_fx_rates()` snapshot (`dashboard/lakehouse/currency.py:115-144`). If `EUR/USD` shifted 8% over the past year, November `2025` prices viewed in `INR`/`EUR` reflect today's exchange rate rather than that day's true historical FX rate `[Inferred]`.
- **Concrete fix:** Fetch historical daily FX rates inside `daily_candles_dag.py` (`public.raw_fx_rates`) and convert by matching `(quote_currency, day)` in SQL.

### `W10` — Binary Floating Point (`DOUBLE PRECISION`) on Monetary Amounts (`Low`)

- **What happens today:** `raw_trades` (`ingestion/consumer.py:24-25`), `raw_candles` (`airflow/dags/daily_candles_dag.py:29-33`), and Python services use IEEE 754 `float` / `DOUBLE PRECISION` rather than exact decimal arithmetic (`NUMERIC` / `Decimal`).
- **Concrete fix:** For institutional/tax ledgers or settlement totals, switch Postgres DDL to `NUMERIC(24, 10)` and Django models/math to `DecimalField` / `decimal.Decimal`.

### `W11` — Full-Table Rebuilds, Exact `COUNT(*)` Scans & Tie-Risk in `agg_hourly_ohlc` (`Medium`)

- **What happens today:**
  1. `dbt/dbt_project.yml:13-14` rebuilds `fact_trades`, `agg_hourly_ohlc`, `agg_daily_volume`, and `reconciliation` from scratch (`+materialized: table`) on every `dbt run`, re-scanning all historical Bronze rows.
  2. `/api/health/` (`dashboard/lakehouse/views.py:315`), every HTML base load (`dashboard/lakehouse/views.py:77`), and `/metrics/` (`dashboard/lakehouse/services.py:409-415`) run **four** exact `SELECT COUNT(*) FROM ...` scans (`dashboard/lakehouse/repository.py:33`), which degrade linearly under PostgreSQL MVCC at tens of millions of rows.
  3. In `dbt/models/marts/agg_hourly_ohlc.sql:14`, `dbt/models/marts/agg_hourly_ohlc.sql:17`, `(array_agg(price order by event_time asc))[1]` is non-deterministic if two Coinbase fills share an identical microsecond timestamp.
- **Concrete fix:** Move marts to dbt `materialized='incremental'` (partitioned by `event_time` / `trade_date`), add `, trade_id asc` / `, trade_id desc` tiebreakers inside `array_agg`, and swap `COUNT(*)` health/metrics gauges cleanly to cached summaries or `pg_class.reltuples` / incremental counters at scale.

### `W12` — Data Quality Blindspots: Empty `quality/expectations/`, Missing Composite/OHLC Invariants & 50% Tolerance (`Medium`)

- **What happens today:**
  - `quality/expectations/.gitkeep` is empty (`0` custom Python/Great Expectations suites, `interview-guide/stage-00-recon-and-plan.md:79`).
  - `dbt/models/schema.yml:1-46` checks single-column `unique`/`not_null` + 7 `accepted_values`, but does **not** verify `(product_id, day)` uniqueness on `stg_candles` or `reconciliation`, OHLC bounds (`high >= low`, `high >= open`, `low <= close`), or `price > 0` dynamically across marts.
  - `dbt/models/marts/reconciliation.sql:29` uses a lenient `> 0.5` (`50%`) divergence bar (`[Inferred]` to fit intermittent laptop runs) and uses `LEFT JOIN` (`:33`) without catching orphan `my_daily` days missing an official candle yet.
  - `airflow/dags/dbt_run_dag.py:21-29` doesn't run `dbt source freshness` (`dbt/models/staging/sources.yml:9-15`) and `/metrics/` tracks row counts rather than stream lag seconds (`NOW() - MAX(ingested_at)`).
- **Concrete fix:** Add singular SQL assertions in `dbt/tests/` (`high < low`, composite unique keys), parameterize `var('recon_tolerance', 0.05)` alongside Producer uptime metadata, switch `reconciliation.sql` to `FULL OUTER JOIN`, add `dbt source freshness` to Airflow, and export `lakehouse_stream_lag_seconds` on `/metrics/`.

### `W13` — Non-Atomic `dbt run >> dbt test` Materialization (`Low`)

- **What happens today:** Inside `airflow/dags/dbt_run_dag.py:21-29`, `dbt_run` overwrites live `analytics.*` mart tables *before* `dbt_test` validates them. If `dbt_test` fails on bad data, Django users already see unvalidated tables in production (`Box 11`).
- **Concrete fix:** Adopt the **Write-Audit-Publish (WAP)** pattern: run dbt into a temporary `analytics_staging` schema, execute `dbt test`, and atomically swap views/schemas (`ALTER SCHEMA ... RENAME` inside a transaction) only when all 13+ checks pass.

---

## Section D: Serving, UX & CI Test Coverage Gaps (`W14`–`W16`)

### `W14` — Multi-Worker Memory Cache, External CDN & Hybrid Live UX Discrepancies (`Low`)

- **What happens today:**
  - Gunicorn runs 3 OS workers (`--workers 3` in `dashboard/Dockerfile:18`), giving each worker its own isolated 300s `_FX_CACHE` dict (`dashboard/lakehouse/currency.py:42-45`) — negligible at `--workers 3`, wasteful at 50 containers without Redis.
  - Chart.js `4.4.4` loads from `cdn.jsdelivr.net` (`dashboard/lakehouse/templates/lakehouse/base.html:9`), breaking offline deployments.
  - On `Overview`, Hero `#ovLivePrice` (`/api/live/` or Coinbase Spot) and the `Market Overview` table row (closed `agg_hourly_ohlc`/`stg_candles`) can show visibly different prices (`$59,671.63` vs `$59,959.76` in `01-overview.png`) without an explanatory source badge on the card; on `Live Stream`, `#liveStreamChart` polls dynamically every `2s` while `#recentTradesBody` (`dashboard/lakehouse/templates/lakehouse/live.html:64-75`) remains static SSR until page reload.
- **Concrete fix:** Vendor `chart.umd.min.js` inside `dashboard/lakehouse/static/`, move `_FX_CACHE` to Redis if scaling >1 container, display source timestamp subtext consistently on Overview Hero vs table prices, and return latest `recent_trades` inside `/api/live/` so `#recentTradesBody` refreshes cleanly alongside the chart.

### `W15` — Filter Submissions Reset Analytics Sub-State & Hardcode 3 Benchmarks (`Low`)

- **What happens today:** Changing `Base Asset`, `Quote`, or `FX Display` in the shared `#globalFilterForm` (`dashboard/lakehouse/templates/lakehouse/base.html:304-338`) submits only those 3 fields via HTML GET, losing active `Analytics & OHLC` parameters (`?zoom=1W&hourly=1&perf_days=30`). Also, `_selected_compare_pairs` (`dashboard/lakehouse/views.py:52-72`) only supports manual URL `?compare=...` overrides cleanly — there is no UI checkbox/dropdown picker on the page for choosing comparison pairs.
- **Concrete fix:** Sync `#globalFilterForm` hidden `<input>` elements inside `analytics.html` (`syncUrlParams`), and add a lightweight multi-select pill bar mapped to `?compare=`.

### `W16` — Mocked CI Blindspot Over Live SQL, dbt & Frontend JS (`High`)

- **What happens today:** Look closely at `.github/workflows/ci.yml:20-26` and `dashboard/lakehouse/tests.py:88-402`: all 10 Django tests mock out `services.*` (`@patch("lakehouse.views.services....")`) against SQLite (`DJANGO_DB_ENGINE=sqlite`), and all 6 ingestion unit tests mock `KafkaProducer` cleanly without touching Postgres or Kafka. As a result, CI **never executes a single SQL query inside `dashboard/lakehouse/repository.py`**, **never runs `dbt run` / `dbt test`**, and **never runs JavaScript syntax/Chart.js tests** on `overview.html`, `live.html`, or `analytics.html`!
- **Why it exists:** Avoids heavy Docker/Postgres setup delays so CI runs quickly on every push `[Inferred]`.
- **Concrete fix:** Add a second job inside `.github/workflows/ci.yml` using `services: postgres:16`, loading deterministic fixture rows into `public.raw_trades` and `public.raw_candles`, executing `cd dbt && dbt run --profiles-dir . && dbt test --profiles-dir .`, running `repository.py` integration queries cleanly against real Postgres, and checking HTML pages cleanly via Playwright headless smoke checks.

---

## Prioritized Remediation Roadmap (`Next 14 Days`)

1. **Days 1–2 (Immediate Safety & Reliability):**
   - Fail boot if `not DEBUG` uses default `SECRET_KEY` (`W2`); stop leaking `status.error` in non-debug HTML (`W3`); catch `KafkaError` inside `ingestion/producer.py:on_message` (`W5`).
   - Add API auth / rate-limit middleware for public `/api/*` & `/metrics/` (`W1`), plus Kafka Docker named volume (`W7`).
2. **Days 3–7 (Financial & Pipeline Accuracy):**
   - Switch consumer to manual offset commit after DB batch `commit()` (`W6`).
   - Fix `fact_trades` / `agg_daily_volume` `_usd` column naming (`W8`), add deterministic `trade_id` tiebreaker in `agg_hourly_ohlc.sql` (`W11`), add singular OHLC & combo tests (`W12`), and export `lakehouse_stream_lag_seconds` cleanly.
3. **Days 8–14 (Production Scale & Real Integration CI):**
   - Convert dbt marts to incremental + Write-Audit-Publish (`W11`, `W13`), add Postgres `services:` + `dbt test` CI job (`W16`), vendor Chart.js (`W14`), and refresh `#recentTradesBody` dynamically via `/api/live/` (`W14`).

---

## New Terms Introduced in Stage 9

| Term | Plain-English Definition | Analogous Picture | Where Applicable Here |
|---|---|---|---|
| **Sequential MVCC Scan** | PostgreSQL behavior requiring `SELECT COUNT(*)` to read live tuple visibility metadata across the whole table rather than consulting a cached count. | Counting every valid check in a ledger stack by hand because pending edits make a static sticky-note total inaccurate. | `dashboard/lakehouse/repository.py:33` (`W11`) |
| **Time-Travel FX Bias** | Applying today's exchange rate retroactively to past months' historical prices instead of the exchange rate active on each past day. | Converting 1995 European car prices using 2026 Euro rates without checking historical FX rates. | `dashboard/lakehouse/services.py:145-161` (`W9`) |
| **Auto-Commit Offset Window** | Timing mismatch in Kafka consumers when periodic background offset commits execute independently of database transaction commits. | Checking an item off your delivery checklist on a timer slightly before or after handing over the parcel. | `ingestion/consumer.py:60-93` (`W6`) |
| **Mock Blindspot** | Condition where unit tests mock collaborators (e.g. `@patch`) so CI passes cleanly even if real SQL queries or JS templates break. | Testing flight cockpit switches in a simulator that never spins up the actual jet engine. | `.github/workflows/ci.yml:24-26`, `dashboard/lakehouse/tests.py:88-307` (`W16`) |
| **Reverse Proxy TLS Termination** | Placing Nginx/Caddy/ALB in front of Gunicorn to decrypt HTTPS traffic cleanly and pass `X-Forwarded-Proto: https` headers inward. | An armored security reception desk checking badges and unsealing mail before handing envelopes to internal staff. | `dashboard/config/settings.py:104` (`W4`) |

---

**STOPPED AT STAGE 9:** Reply **`next`** to proceed to **Stage 10: Rapid Revision Cheat Sheet, Whiteboard Sheets, Glossary & Author Questions** (plus initial guide compilation).
