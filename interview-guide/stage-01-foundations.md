# Stage 1 — Zero-Knowledge Foundations

Everything in **Crypto Market Data Lakehouse** rests on clear, practical building blocks. This stage introduces each concept from scratch, explains why it exists, gives a tiny example, and points directly to where it lives in this repository.

> Every bolded technical term introduced below is also collected at the end of this stage so nothing is ever left undefined.

---

## 1. Python Runtime & Configuration Foundations

### Python & Virtual Environment (`.venv`)

- **What it is:** **Python** is the general-purpose programming language running the ingestion scripts, Airflow DAGs, dbt tool, and Django web app. A **virtual environment (`.venv`)** is an isolated copy of Python and installed packages stored inside the project folder.
- **Analogy:** Keeping separate toolboxes for separate jobs so wrench sizes from one project never break bolts on another.
- **Why it exists:** Different projects require conflicting package versions (for instance, `django>=5.1,<6.1` vs older Django). Without activating `.venv`, your terminal runs system Python, triggering `ModuleNotFoundError` for packages installed inside `.venv`.
- **Tiny example:** Run `python -m venv .venv`, activate it, then `pip install -r requirements.txt` (`requirements.txt:1-10`).
- **In this repo:** `requirements.txt:1-10`, `.github/workflows/ci.yml:16-18`, `.gitignore:4-5`.

### Environment Variables & `.env`

- **What it is:** **Environment variables** are key-value configuration strings injected into a running program from the operating system or a local **`.env` file** (`KEY=value`).
- **Analogy:** Sticky notes taped outside a machine saying which database address and password to use, instead of welding secrets into the engine block.
- **Why it exists:** The same code runs on your laptop (`PG_HOST=localhost`), inside Docker containers (`PG_HOST=host.docker.internal`), and in CI without rewriting Python files or leaking secrets into Git.
- **Tiny example:** `PG_PORT=5432` read via `os.getenv("PG_PORT", "5432")`.
- **In this repo:** `.env.example:1-15`, `ingestion/settings.py:6`, `ingestion/db.py:7`, `dashboard/config/settings.py:9`, `docker-compose.yml:25-27`.

---

## 2. Networks, Protocols & Data Formats

### JSON (JavaScript Object Notation)

- **What it is:** A lightweight text format representing structured data as key-value objects (`{"price": "60000"}`) and lists (`[1, 2, 3]`).
- **Analogy:** A universal shipping label format readable by Python, JavaScript browsers, Kafka, and databases alike.
- **Why it exists:** Coinbase sends trade ticks as JSON, Kafka stores serialized UTF-8 JSON bytes, Django APIs return JSON payloads, and templates pass initial chart arrays as JSON scripts.
- **Tiny example:** Coinbase match frame `{"type": "match", "product_id": "BTC-USD", "price": "60000"}` (`ingestion/tests.py:42-53`).
- **In this repo:** `ingestion/producer.py:65`, `ingestion/producer.py:87`, `ingestion/consumer.py:65`, `dashboard/lakehouse/views.py:315`.

### HTTP, REST APIs, Query Parameters & Status Codes

- **What it is:** **HTTP (Hypertext Transfer Protocol)** is the request-response protocol of the web (`GET` fetches data; `POST` submits data). A **REST API** exposes URLs returning structured JSON instead of web pages. **Query parameters** (`?pair=BTC-USD&days=30`) customize a `GET` request. **HTTP status codes** summarize the outcome (`200 OK` success, `503 Service Unavailable`).
- **Analogy:** Ordering from a restaurant counter: you hand in a slip (`GET /api/live/?pair=BTC-USD`), the kitchen replies (`200 OK` + JSON), and the counter interaction ends until you ask again.
- **Why it exists:** Airflow pulls historical daily candles cleanly over REST, browser JavaScript fetches chart updates without reloading pages, and health checks report machine-readable uptime.
- **Tiny example:** `GET /api/candles/?pair=BTC-USD&days=30&currency=USD` returns JSON candle bars (`dashboard/lakehouse/views.py:376-390`).
- **In this repo:** `airflow/dags/daily_candles_dag.py:67`, `airflow/dags/alerting.py:31`, `dashboard/lakehouse/market_feed.py:16`, `dashboard/lakehouse/currency.py:128`, `dashboard/lakehouse/views.py:312-315`.

### WebSockets (`wss://`) vs HTTP Polling

- **What it is:** A **WebSocket** upgrades one HTTP connection into a long-lived two-way pipe where the server pushes messages the instant an event occurs, without waiting for the client to ask again.
- **Analogy:** HTTP polling is repeatedly calling a shop every 2 seconds asking *"Any new sales?"*; WebSocket is staying on an open phone line where the cashier reads out every sale live.
- **Why it exists:** High-frequency crypto trades happen multiple times per second. Opening a fresh HTTP request for every trade would be too slow and get rate-limited.
- **Tiny example:** Subscribe once with `{"type": "subscribe", "channels": ["matches"], "product_ids": ["BTC-USD"]}` (`ingestion/producer.py:69-77`), then receive continuous `match` frames in `on_message` (`ingestion/producer.py:126-135`).
- **In this repo:** `ingestion/settings.py:27`, `ingestion/producer.py:112-157`.

![HTTP vs WebSocket Comparison](assets/diagrams/concept-http-vs-websocket.png)

> **Simple Explanation (Explain Like I'm 10):** Think of checking live game scores two different ways. In the **top orange lane (HTTP Pull)**, you phone your friend every minute asking *'Anything new?'* and hang up each time — perfect for daily summaries or clicking a chart button (`1W`). In the **bottom green lane (WebSocket Push)**, you stay on one continuous speakerphone call (`producer.py` -> Coinbase), so Coinbase yells out every single trade the exact millisecond it occurs without dialing again.

**Detailed Explanation (Step-by-Step):**
1. **Top Band — HTTP / REST Pull (`Airflow / Browser JS -> Coinbase REST / Django`):** Every request (`GET /candles` or `/api/live/?pair=BTC-USD`) opens/reuses an HTTP call, waits for one JSON payload, and finishes (`airflow/dags/daily_candles_dag.py:58-67`, `dashboard/lakehouse/views.py:376-451`). Great for periodic snapshots and user-triggered UI zoom actions.
2. **Bottom Band — WebSocket `wss://` Persistent Push (`ingestion/producer.py -> Coinbase WS Feed`):** The client performs one HTTP upgrade handshake and sends a JSON subscription (`{"type": "subscribe", "channels": ["matches"], ...}`, `ingestion/producer.py:69-77`), then continuously receives sub-second match frames over the open bidirectional socket (`ingestion/producer.py:112-157`) without HTTP handshake overhead or polling rate limits.

### Prometheus Exposition Format (`/metrics/`)

- **What it is:** A simple plain-text line format (`# HELP`, `# TYPE`, and `metric_name{label="value"} number`) scraped periodically by monitoring servers like Prometheus.
- **Analogy:** A hospital monitor screen displaying steady numeric vitals (`heart_rate 72`) so alarms can fire automatically if numbers drop.
- **Why it exists:** Gives operations tools a zero-UI, machine-readable feed of warehouse connectivity and data quality (`lakehouse_db_up`, `lakehouse_reconciliation_ok_ratio`).
- **Tiny example:**
  ```text
  # TYPE lakehouse_db_up gauge
  lakehouse_db_up 1
  ```
- **In this repo:** `dashboard/lakehouse/services.py:398-432`, `dashboard/lakehouse/views.py:454-459`, `dashboard/lakehouse/urls.py:22`.

---

## 3. Streaming, Queues & Concurrency

### Apache Kafka (Topics, Producers, Consumers, Consumer Groups, `acks`, Retries)

- **What it is:** **Apache Kafka** is a distributed append-only log that stores streams of events in named channels called **topics** (`trades.raw`). **Producers** write events to a topic; **Consumers** read events using a tracked **consumer group** (`trade-loader`) that remembers the reader's position (**offset**).
- **Analogy:** Kafka is a numbered conveyor-belt ledger at a warehouse: delivery trucks (`producer.py`) drop boxes onto belt `trades.raw`, and workers (`consumer.py`) load boxes onto shelves at their own speed without dropping boxes if a worker pauses.
- **Why it exists:** Decouples fast exchange bursts from database writes and prevents data loss if PostgreSQL restarts briefly. Configuring **`acks="all"`** waits for broker write confirmation, and **`retries`** automatically retries transient send glitches.
- **Tiny example:** `producer.send("trades.raw", data)` (`ingestion/producer.py:107`) paired with `KafkaConsumer("trades.raw", group_id="trade-loader")` (`ingestion/consumer.py:62-68`).
- **In this repo:** `ingestion/settings.py:29-32`, `ingestion/producer.py:58-66`, `ingestion/consumer.py:60-101`, `docker-compose.yml:2-16`.

![Kafka Decoupled Stream Buffer](assets/diagrams/concept-kafka-buffer.png)

> **Simple Explanation (Explain Like I'm 10):** Imagine five stations along a candy-packing conveyor line. Instead of Coinbase throwing chocolates straight onto a warehouse shelf (which drops pieces whenever the cleaner pauses), **`producer.py` places every trade onto Kafka's moving storage belt (`trades.raw`)**, and **`consumer.py` picks them off in calm batches** into PostgreSQL — so even during huge trade bursts or database restarts, zero ticks get lost.

**Detailed Explanation (Step-by-Step):**
1. **Ingestion Producer (`Stations 1–2`: `Coinbase WS -> producer.py`):** Captures real-time `match` JSON frames, assigns thread-safe sequence checks (`SequenceTracker`), and publishes to Kafka with durability guarantees (`acks=all`, `retries=5`, `ingestion/settings.py:31-32`, `ingestion/producer.py:58-107`).
2. **Shock Absorber Log (`Station 3`: Kafka Topic `trades.raw`):** Acts as a durable disk-backed commit log decoupling exchange burst velocity from Postgres disk latency (`docker-compose.yml:2-16`).
3. **Batch Consumer & Warehouse (`Stations 4–5`: `consumer.py -> Postgres raw_trades`):** Group `trade-loader` tracks broker offsets and commits batched `INSERT` statements per `BATCH_COMMIT_SIZE` (`ingestion/consumer.py:60-101`), absorbing brief DB maintenance cleanly without back-pressuring Coinbase sockets.

### Sequence Numbers, Threads, Locks & Graceful Shutdown

- **What it is:** A **thread** runs concurrent work inside one process (for example, opening one WebSocket per coin in `WS_MODE=per_pair`). A **mutex lock** (`threading.Lock`) allows only one thread at a time to update shared memory so counts never corrupt (**thread safety**). **Graceful shutdown** catches OS termination signals (`SIGINT`, `SIGTERM`) using a shared **`threading.Event`** flag to close sockets and flush buffers before exiting.
- **Analogy:** A shared notebook (`_last_sequence`) where workers must pick up the one pen (`_lock`) before writing, plus an emergency closing bell (`stop_event`) so cashiers finish ringing up current items before locking the store.
- **Why it exists:** Without locks, multiple WebSocket worker threads updating `SequenceTracker` simultaneously could race and miscompute gaps (`ingestion/producer.py:29-46`). Without closing active sockets and flushing Kafka on shutdown, buffered trades could be lost.
- **Tiny example:** `tracker.observe("BTC-USD", 105)` returns gap `3` if previous sequence was `101` (`ingestion/tests.py:25-29`).
- **In this repo:** `ingestion/producer.py:29-56`, `ingestion/producer.py:160-200`, `dashboard/lakehouse/currency.py:42-45` (`_FX_LOCK`).

---

## 4. Databases, Data Lakehouse & SQL Modeling

### Relational Databases, PostgreSQL Schemas (`public` vs `analytics`) & `TIMESTAMPTZ`

- **What it is:** **PostgreSQL** is a client-server relational database organizing tables into named folders called **schemas**. **`TIMESTAMPTZ`** stores timestamps anchored cleanly to UTC time zones.
- **Analogy:** Two filing cabinets in one office: `public` holds messy raw receipts as they arrive; `analytics` holds audited, cleaned ledgers ready for reports.
- **Why it exists:** Separating raw landing tables from transformed tables lets Kafka writers, Airflow batch jobs, dbt transforms, and Django dashboard readers access PostgreSQL concurrently without file locks.
- **Tiny example:** Raw trades land in `public.raw_trades` (`ingestion/consumer.py:19`); cleaned trades live in `analytics.fact_trades` (`dashboard/lakehouse/models.py:43`).
- **In this repo:** `ingestion/consumer.py:18-31`, `airflow/dags/daily_candles_dag.py:25-39`, `dbt/profiles.yml:10-11`, `dashboard/config/settings.py:73-82`.

### Composite B-Tree Indexes

- **What it is:** A database **B-tree index** is a sorted lookup tree maintained alongside a table. A **composite index** sorts by column A first (`product_id`) and column B second (`event_time DESC`).
- **Analogy:** The alphabetical index at the back of a textbook sorted first by Topic (`BTC-USD`) and then newest page first (`event_time DESC`), letting you jump directly to recent Bitcoin trades instead of flipping all 5,000 pages.
- **Why it exists:** Dashboard charts repeatedly query the newest rows for *one* pair (`WHERE product_id = %s ORDER BY event_time DESC LIMIT 50`). Without an index, Postgres scans and sorts the entire table.
- **Tiny example:** `CREATE INDEX IF NOT EXISTS idx_raw_trades_product_time ON raw_trades (product_id, event_time DESC)` (`ingestion/consumer.py:29-30`).
- **In this repo:** `ingestion/consumer.py:29-30`, `airflow/dags/daily_candles_dag.py:35-36`, `dbt/models/marts/fact_trades.sql:3-5`, `dbt/models/marts/agg_hourly_ohlc.sql:3-5`.

![Database Composite B-Tree Index](assets/diagrams/concept-db-index.png)

> **Simple Explanation (Explain Like I'm 10):** Picture finding the newest Bitcoin prices inside a 5-million-page ledger. Taking the **left orange path (Without Index)** means reading every single page from page `1` across all coins and sorting notes in your lap (`O(N)` — slower as history grows). Taking the **right green path (Composite Index)** lets you flip straight to the `'BTC-USD'` tab, which is already stacked newest-first (`DESC`), and lift only the top `50` lines in milliseconds.

**Detailed Explanation (Step-by-Step):**
1. **Top Query Pattern:** Dashboard endpoints repeatedly execute `SELECT * FROM public.raw_trades WHERE product_id = 'BTC-USD' ORDER BY event_time DESC LIMIT 50` (and analogous `ORDER BY event_time DESC` slices on `fact_trades` and `agg_hourly_ohlc`).
2. **Left Path — Without Index (Sequential Scan + Sort):** PostgreSQL scans every row across all `9` tracked pairs, filters non-`BTC-USD` rows in memory/disk, sorts qualifying timestamps descending, and truncates to `50` — scaling linearly `O(N)` with table growth.
3. **Right Path — Composite B-Tree `(product_id, event_time DESC)`:** Built at ingestion DDL (`ingestion/consumer.py:29-30`, `airflow/dags/daily_candles_dag.py:35-36`) and via dbt `post_hook` (`dbt/models/marts/fact_trades.sql:3-5`, `dbt/models/marts/agg_hourly_ohlc.sql:3-5`). Postgres jumps `O(log N)` directly to the leading `BTC-USD` leaf tail already sorted newest-first and reads only `50` rows.

### ELT vs ETL & Medallion Architecture (Bronze / Silver / Gold)

- **What it is:** In **ELT (Extract, Load, Transform)**, raw data is loaded into the warehouse immediately before cleaning, unlike **ETL** which cleans before loading. In the **Medallion architecture**:
  - **Bronze (`public.raw_*`):** Exact append-only raw records.
  - **Silver (`stg_*` views):** Cleaned, filtered, deduplicated models.
  - **Gold (`dim_*`, `fact_*`, `agg_*`, `reconciliation`):** Indexed analytics tables ready for UI queries.
- **Analogy:** Storing original unedited video footage (**Bronze**), tagging and trimming takes cleanly without deleting the original tape (**Silver**), and publishing final highlight reels (**Gold**).
- **Why it exists:** If a transformation formula has a bug, you fix the SQL and re-run **Transform** without re-downloading months of lost market data (`README.md:138`).
- **In this repo:** `dbt/dbt_project.yml:9-14`, `dbt/models/staging/`, `dbt/models/marts/`, `README.md:138`.

![Bronze Silver Gold ELT Layers](assets/diagrams/concept-elt-layers.png)

> **Simple Explanation (Explain Like I'm 10):** Follow one golden kitchen rule across the three colored cards from left to right: **1. Bronze (amber)** locks away every raw grocery receipt untouched so history can never be lost; **2. Silver (blue)** hangs virtual clean glasses over those receipts (`SQL views` using zero extra storage) to hide duplicate slips and invalid zeros; and **3. Gold (green)** cooks pre-sorted summary scorecards (`dim_pair`, hourly candles, reconciliation) with fast indexes ready for web charts.

**Detailed Explanation (Step-by-Step):**
1. **Layer 1 — Bronze (`public.raw_trades`, `public.raw_candles`):** Stores exact unmodified payloads in append-only PostgreSQL tables (`dbt/models/staging/sources.yml:1-15`), guaranteeing replayability even if downstream business rules change.
2. **Layer 2 — Silver (`analytics.stg_trades`, `stg_candles`):** Compiled by `dbt` as `materialized: view` (`dbt/dbt_project.yml:9-14`), applying `ROW_NUMBER()` partition deduplication (`ASC` on `trade_id`, `DESC` on daily candle revisions) and numeric sanity filters (`price > 0`, `size > 0`, `volume >= 0`) with zero duplicate disk storage.
3. **Layer 3 — Gold (`dim_pair`, `fact_trades`, `agg_hourly_ohlc`, `agg_daily_volume`, `reconciliation`) & Why ELT Wins:** Materialized tables indexed via `post_hook` speed up Django APIs; per the bottom strip (`README.md:138`), fixing a bug in OHLC or reconciliation logic only requires editing SQL and re-running `dbt` without re-fetching external APIs.

### dbt (`source()`, `ref()`, Views vs Tables, Tests, Freshness & `post_hook`)

- **What it is:** **dbt (data build tool)** compiles SQL `SELECT` models into database **views** (saved virtual queries taking zero duplicate disk space) or materialized **tables** (stored physical copies for fast reads). **`source()`** points to raw tables; **`ref()`** links models together so dbt builds dependencies in the right order. **Data tests** assert rules like `unique` and `not_null`; **`post_hook`** executes extra SQL (like index creation) right after building a model.
- **Analogy:** An automated assembly line of SQL recipes where dbt checks ingredient freshness (`sources.yml`), builds parts in order (`ref()`), runs quality checks (`schema.yml`), and stamps indexes onto finished parts (`post_hook`).
- **Why it exists:** Replacing manual SQL scripts with version-controlled, dependency-aware models and automated data quality gates (`13` tests).
- **Tiny example:** `from {{ ref('stg_trades') }}` in `dbt/models/marts/fact_trades.sql:21`.
- **In this repo:** `dbt/models/staging/sources.yml:1-15`, `dbt/models/schema.yml:1-46`, `dbt/models/marts/fact_trades.sql:1-7`, `dbt/models/marts/agg_hourly_ohlc.sql:1-7`.

### SQL Window Functions & Ordered `array_agg`

- **What it is:** A **SQL window function** (`ROW_NUMBER() OVER (PARTITION BY ... ORDER BY ...)`) computes values across related rows without collapsing them into a single summary row like `GROUP BY`. **`array_agg(price ORDER BY event_time)`** collects ordered values inside a group into an array so `[1]` picks the first or last price.
- **Analogy:** Numbering runners separately inside each race lane (`PARTITION BY trade_id`) so every lane picks runner `#1` cleanly—even if Kafka delivered duplicate messages.
- **Why it exists:** Solves Kafka at-least-once duplicate deliveries cleanly in Silver SQL (`where rn = 1`), and lets PostgreSQL compute chronological `open`/`close` prices cleanly without native `FIRST()`/`LAST()` aggregates (`dbt/models/marts/agg_hourly_ohlc.sql:9-17`).
- **In this repo:** `dbt/models/staging/stg_trades.sql:4-21`, `dbt/models/staging/stg_candles.sql:4-22`, `dbt/models/marts/agg_hourly_ohlc.sql:14-17`.

---

## 5. Orchestration & Scheduling

### Apache Airflow (DAGs, Operators, `>>`, Schedules & Callbacks)

- **What it is:** **Apache Airflow** schedules and monitors batch pipelines written in Python. A **DAG (Directed Acyclic Graph)** defines tasks and their one-way order (`task_a >> task_b`, never looping back). **Operators** wrap concrete work (`PythonOperator`, `TriggerDagRunOperator`, `BashOperator`). **Callbacks** (`on_failure_callback`) run automatically when a task fails.
- **Analogy:** A programmable air-traffic controller that launches plane #1 (`daily_candles`) on a daily timetable (`@daily`), confirms landing, waves plane #2 (`dbt_transform`) onto the runway, and radios an alert if either engine stalls.
- **Why it exists:** Ensures daily Coinbase candles fetch cleanly with automatic retries (`retries: 2`), automatically runs `dbt run >> dbt test` right after loading, and notifies `ALERT_WEBHOOK_URL` on errors.
- **Tiny example:** `load_candles >> trigger_dbt` (`airflow/dags/daily_candles_dag.py:114`) triggers `dbt_run >> dbt_test` (`airflow/dags/dbt_run_dag.py:29`).
- **In this repo:** `airflow/dags/daily_candles_dag.py:93-114`, `airflow/dags/dbt_run_dag.py:8-29`, `airflow/dags/alerting.py:9-35`.

---

## 6. Web Backend, Browser Frontend & Static Serving

### Django MVT, Unmanaged Models (`managed = False`), URLs, Templates & Filters

- **What it is:** **Django** routes incoming URLs (`urls.py`) to Python **Views** (`views.py`), which fetch data (via **Models** or SQL repositories) and render HTML **Templates** (using formatting **template filters**). Setting **`managed = False`** tells Django to read existing dbt tables in Admin without touching their schema during migrations.
- **Analogy:** Receptionist (`urls.py`) hands a request to a chef (`views.py`), who reads existing pantry shelves (`managed = False` / `repository.py`), plates the dish (`templates/*.html`), and adds garnishes (`lakehouse_extras.py`).
- **Why it exists:** Gives structured URL routing, Read-Only Admin (`DimPairAdmin`, `FactTradeAdmin`), SQL safety, and automated web test clients (`Client`, `SimpleTestCase`) in one framework.
- **Tiny example:** Custom filter `{{ latest_price|fmt_price:currency_symbol }}` formats `59926.69` as `$59,926.69` (`dashboard/lakehouse/templatetags/lakehouse_extras.py:19-26`).
- **In this repo:** `dashboard/config/urls.py:4-7`, `dashboard/lakehouse/urls.py:7-23`, `dashboard/lakehouse/models.py:4-50`, `dashboard/lakehouse/admin.py:6-46`, `dashboard/lakehouse/templatetags/lakehouse_extras.py:19-67`.

### WSGI, Gunicorn & WhiteNoise Static Assets

- **What it is:** **WSGI (Web Server Gateway Interface)** is the standard Python interface between web servers and frameworks like Django. **Gunicorn** runs multiple parallel Python worker processes behind HTTP, while **WhiteNoise** middleware serves pre-collected, compressed CSS/images (`collectstatic`) straight from the app container.
- **Analogy:** Django's `runserver` is one food-truck window; **Gunicorn** opens 3 parallel service windows (`--workers 3`), and **WhiteNoise** keeps pre-packed condiments right at each window.
- **Why it exists:** `manage.py runserver` is unsafe and single-threaded for production; packaging Gunicorn + WhiteNoise inside `dashboard/Dockerfile` makes the web container self-contained and production-ready.
- **In this repo:** `dashboard/config/wsgi.py:1-6`, `dashboard/config/settings.py:36`, `dashboard/config/settings.py:96-101`, `dashboard/Dockerfile:14-18`.

### Frontend JavaScript (`fetch`, `AbortController`) & Chart.js

- **What it is:** Browser-side JavaScript calls Django `/api/.../` endpoints asynchronously using **`fetch()`**, attaches an **`AbortController`** to cancel overlapping slow responses when the user clicks fast, and updates interactive HTML `<canvas>` charts rendered by **Chart.js** without refreshing the whole page.
- **Analogy:** Changing TV channels smoothly with a remote (`fetch` + `chart.update()`) while canceling old channel signals mid-tune (`AbortController`), instead of unplugging the TV on every click.
- **Why it exists:** Keeps live ticking charts smooth (`dashboard/lakehouse/templates/lakehouse/live.html`) and ensures zooming candles (`1W / 1M / 1Y / ALL`) updates only the candlestick card (`dashboard/lakehouse/templates/lakehouse/analytics.html:243-259`).
- **In this repo:** `dashboard/lakehouse/templates/lakehouse/base.html:9`, `dashboard/lakehouse/templates/lakehouse/overview.html:193-215`, `dashboard/lakehouse/templates/lakehouse/live.html:152-186`, `dashboard/lakehouse/templates/lakehouse/analytics.html:243-272`.

---

## 7. Containers, Testing & CI/CD Foundations

### Docker, Dockerfiles, Compose Profiles & `host.docker.internal`

- **What it is:** **Docker** packages software and OS dependencies into repeatable blueprints (**images**) that run as isolated processes (**containers**). A **Dockerfile** holds image build commands; **`docker-compose.yml`** wires multiple containers together cleanly, using optional **`profiles`** (`web`, `docker-postgres`) to toggle extra services. **`host.docker.internal`** is Docker's special hostname letting a container reach a database running directly on the host machine.
- **Analogy:** Sealed shipping containers carrying pre-wired kitchens (`airflow` with `dbt-postgres`, `dashboard` with `gunicorn`) that can still plug into a local power outlet (`host.docker.internal:5432`) without clashing.
- **Why it exists:** Anyone can boot Kafka, Postgres, Airflow, dbt, and Django identically on Windows, macOS, or Linux without manual server installs.
- **In this repo:** `airflow/Dockerfile:1-3`, `dashboard/Dockerfile:1-18`, `docker-compose.yml:1-109`.

### Unit Testing, Mocking, SQLite Switching & GitHub Actions CI (`ruff`)

- **What it is:** **Unit tests** verify functions quickly in isolation; **mocking** (`unittest.mock.patch`, `MagicMock`) swaps out real Kafka/Postgres/network calls with fake responses. **Continuous Integration (CI)** automatically runs linter checks (**Ruff** checks style and **isort** checks import alphabetical order) and tests on every Git push.
- **Analogy:** Testing a car dashboard's warning lights on a workbench using simulated sensor signals (`MagicMock` + SQLite) before hitting the highway.
- **Why it exists:** GitHub Actions Ubuntu runners have no live Kafka broker or warehouse Postgres—switching Django tests to SQLite (`DJANGO_DB_ENGINE=sqlite`) lets CI validate routes, SQL math, alerts, and APIs in under 10 seconds.
- **In this repo:** `ingestion/tests.py:13-97`, `dashboard/config/settings.py:65-71`, `dashboard/lakehouse/tests.py:9-422`, `pyproject.toml:1-3`, `.github/workflows/ci.yml:1-26`.

---

## 8. Crypto & Financial Market Domain Concepts

- **Trading Pair (`BASE-QUOTE`):** E.g., `BTC-USD` trades `BTC` (**base asset**) priced in `USD` (**quote currency**). Split cleanly by `pair_base_currency` and `pair_quote_currency` (`dashboard/lakehouse/currency.py:48-55`).
- **Match Trade vs Bid/Ask Ticker:** A **match trade** is a real executed transaction (`price`, `size`, `side` = buyer/seller maker side) streamed over WebSocket (`ingestion/producer.py:87-109`); **Bid/Ask** in `/products/{pair}/ticker` are the highest buy and lowest sell prices currently waiting on the exchange order book (`dashboard/lakehouse/market_feed.py:25-26`).
- **OHLCV Candlestick:** Summarizes price movement inside a time bucket (`1 hour` or `1 day`): **Open** (first trade price), **High** (max), **Low** (min), **Close** (last trade price), and **Volume** (sum of asset traded). *Crucial API detail:* Coinbase candles arrive as `[time, low, high, open, close, volume]`, not OHLC order (`airflow/dags/daily_candles_dag.py:59-67`).
- **USD-Pivot FX Conversion:** To convert any source currency (`EUR`, `GBP`, `USD`) into any display currency (`INR`, `JPY`, `EUR`), amounts convert to `USD` first and then to target using Coinbase's USD rate map: `(amount / from_rate) * to_rate` (`dashboard/lakehouse/currency.py:97-112`).
- **Normalized Percentage Return:** Rebases differently priced assets (`$60,000 BTC` vs `$0.15 ADA`) to `0%` on Day 1 of the chart window so growth rates compare cleanly side by side (`dashboard/lakehouse/services.py:164-193`).
- **Batch vs Stream Reconciliation:** Comparing locally streamed daily trade volume against official Coinbase daily candle volume to classify each `(product_id, day)` as `OK` (`<= 50%` difference), `DIVERGENT` (`> 50%` difference, e.g. partial-day stream), or `NO_STREAM_DATA` (`0` streamed trades that day) (`dbt/models/marts/reconciliation.sql:20-35`).

---

## 9. Terms Defined in Stage 1 (Added to Master Glossary)

`acks`, `Aggregation`, `Apache Airflow`, `Apache Kafka`, `B-tree Index`, `Base Asset`, `Bid / Ask`, `Bronze Layer`, `CI/CD`, `Consumer`, `Consumer Group`, `Container`, `DAG`, `dbt`, `Django`, `Docker`, `Docker Compose Profile`, `ELT`, `Environment Variable`, `Foreign Exchange (FX) Pivot`, `Gold Layer`, `Graceful Shutdown`, `Gunicorn`, `host.docker.internal`, `HTTP`, `HTTP Status Code`, `Image (Docker)`, `isort`, `JSON`, `Lock (Mutex)`, `Match Trade`, `Medallion Architecture`, `Mocking`, `MVT (Model-View-Template)`, `Normalized Return`, `Offset`, `OHLCV`, `Operator (Airflow)`, `PostgreSQL`, `post_hook`, `Producer`, `Prometheus Exposition`, `Query Parameter`, `Quote Currency`, `Reconciliation`, `ref()`, `REST API`, `Ruff`, `Schema`, `Sequence Number`, `Silver Layer`, `SQLite Test Override`, `Thread Safety`, `TIMESTAMPTZ`, `Topic`, `Unit Test`, `Unmanaged Model (managed = False)`, `View vs Table`, `Virtual Environment (.venv)`, `WebSocket`, `WhiteNoise`, `Window Function (ROW_NUMBER)`, `WSGI`.
