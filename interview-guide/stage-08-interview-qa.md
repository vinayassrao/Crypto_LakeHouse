# Stage 8: Categorized Interview Question Bank (118 Complete Questions)

> **How to use this question bank:** Each question mirrors what senior engineers actually ask in Data Engineer, Python/Django Backend, and Platform/SRE interviews when exploring **Crypto Market Data Lakehouse**. Every entry includes a **30–90 second spoken answer**, exact repo-relative `file:line` anchors mapped to **Stage 1.5 Boxes `1`–`15` / Arrows `A`–`T`**, and the **likely follow-up**.
>
> *(Includes all `108` core domain questions across Categories `1`–`9` plus `10` Stage 11 diagram whiteboard probes `Q109`–`Q118` in Category `10`.)*

## Category Index (`Q001`–`Q118`)

| # | Category | Question IDs | Count | Primary Focus |
|---:|---|---|---:|---|
| 1 | **Architecture & System Design** | `Q001`–`Q012` | 12 | End-to-end streaming + batch + ELT flow (`Boxes 1`–`15`), failure domains, scale |
| 2 | **Streaming Ingestion, WebSockets & Kafka** | `Q013`–`Q024` | 12 | `producer.py`, `SequenceTracker`, `WS_MODE`, KRaft Kafka, `consumer.py` |
| 3 | **Batch Orchestration, Airflow & Alerting** | `Q025`–`Q036` | 12 | `daily_candles_dag.py`, `dbt_run_dag.py`, `airflow-db`, `alerting.py` |
| 4 | **Warehouse Schema, SQL & dbt Modelling** | `Q037`–`Q048` | 12 | Bronze/Silver/Gold, `ROW_NUMBER()`, `array_agg(...)[1]`, `reconciliation.sql`, `13` tests |
| 5 | **Django Backend, APIs, FX & Live Fallback** | `Q049`–`Q060` | 12 | `views.py`, `repository.py`, `services.py`, `currency.py`, read-only `/admin/` |
| 6 | **Frontend UI, Chart.js & AJAX Interactivity** | `Q061`–`Q072` | 12 | `base.html`, Chart.js wicks, `AbortController`, sparklines, `history.replaceState` |
| 7 | **Infrastructure, Docker, Deployment & Observability** | `Q073`–`Q084` | 12 | Compose `--profile`, Gunicorn + WhiteNoise, `/metrics/`, `.github/workflows/ci.yml` |
| 8 | **Debugging & Incident Response ("What Breaks When...")** | `Q085`–`Q096` | 12 | Broker outages, DB disconnects, stale feeds, bad frames, webhook errors |
| 9 | **Honest Weaknesses, Trade-Offs & Role-Specific Probes** | `Q097`–`Q108` | 12 | Known gaps, engineering maturity, Data Eng vs Backend vs SRE framing |
| 10 | **Approved Architecture Diagram Probes (Stage 11)** | `Q109`–`Q118` | 10 | Box-by-box & arrow-by-arrow whiteboard walkthroughs (`Boxes 1`–`15`, `Arrows A`–`T`) |

---

## Category 1: Architecture & System Design (`Q001`–`Q012`)

### `Q001` · *Introductory* — Walk me through what your Crypto Market Data Lakehouse does end-to-end in 60 seconds.

- **Spoken Answer:** We ingest live cryptocurrency trades from Coinbase Exchange's public WebSocket (`Box 1`) into a threaded Python producer (`Box 3`), stream them through Apache Kafka (`Box 4`) into a consumer (`Box 5`) that lands raw ticks into PostgreSQL's Bronze `public.raw_trades` table (`Box 9`). Alongside that streaming path, an Apache Airflow `@daily` DAG (`Box 6`) pulls 350 days of official daily candles from Coinbase REST (`Box 2`) into `public.raw_candles` and triggers a dbt DAG (`Box 8`). dbt builds Silver deduplication views (`Box 10`) and Gold analytics tables (`Box 11`), runs 13 schema quality gates (`Box 12`), and cross-checks streamed volume against official exchange volume in `reconciliation`. Finally, a Django web app (`Box 13`) serves a 4-tab Chart.js dashboard (`Box 14`), 10 JSON APIs, read-only `/admin/`, and Prometheus `/metrics/` (`Box 15`).
- **Code Anchor:** `README.md:1-24`, `stage-01.5-architecture-sync.md` (locked Boxes `1`–`15`).
- **Likely Follow-Up:** *Why have both a WebSocket trade stream AND a daily REST candle batch job?* -> **Hint:** Trades capture live intraday ticks cleanly; REST candles supply 350 days of backfill history and an independent volume ground truth (`reconciliation.sql`).

### `Q002` · *Mid* — Why is this an ELT architecture rather than ETL?

- **Spoken Answer:** Both `consumer.py` (`Arrow D`) and `daily_candles_dag.py` (`Arrow F`) append raw un-cleaned payloads directly into `public.raw_trades` and `public.raw_candles` (`Box 9`) without transforming business logic first. All deduplication, zero-price filtering, and aggregations live in SQL inside dbt (`Boxes 10`–`11`). As `README.md:138` explains, storing raw data first means if we discover a bug in hourly OHLC calculation or want a tighter reconciliation threshold, we just update SQL and run `dbt run` without losing or re-fetching history `[From commits/docs]`.
- **Code Anchor:** `ingestion/consumer.py:33-37`, `dbt/models/staging/stg_trades.sql:1-23`, `README.md:138`.
- **Likely Follow-Up:** *When would ETL be mandatory before writing to `public.raw_*`?* -> **Hint:** Handling regulated PII/PCI secrets that cannot legally hit raw storage unredacted.

### `Q003` · *Mid* — What problem does PostgreSQL solve here compared to DuckDB or SQLite?

- **Spoken Answer:** We have four concurrent writers and readers sharing one database: `ingestion/consumer.py` appending live ticks continuously, Airflow's `daily_candles` inserting batch candles, dbt dropping/rebuilding views and mart tables, and Django handling concurrent HTTP user/API requests. File-based engines like DuckDB or SQLite enforce a single-writer lock (`README.md:139`) `[From commits/docs]`. PostgreSQL (`warehouse` db) handles concurrent MVCC reads/writes effortlessly, while SQLite is isolated strictly to zero-dependency CI unit tests (`DJANGO_DB_ENGINE=sqlite`).
- **Code Anchor:** `README.md:139`, `dashboard/config/settings.py:65-82`, `.github/workflows/ci.yml:24-26`.
- **Likely Follow-Up:** *At 10 billion trades, would PostgreSQL still hold up?* -> **Hint:** We'd swap `dbt-postgres` to Snowflake/BigQuery or partition via TimescaleDB (`README.md:139`, `README.md:155`).

### `Q004` · *Mid* — Explain the Bronze, Silver, and Gold boundaries in your lakehouse.

- **Spoken Answer:** **Bronze (`public` schema, Box `9`)** contains append-only raw landings (`raw_trades`, `raw_candles`) with no uniqueness constraints so ingestion never drops packets on replay. **Silver (`analytics` views, Box `10`)** holds `stg_trades` and `stg_candles` materialized as SQL views that deduplicate via `ROW_NUMBER()` and remove invalid `<= 0` trades without duplicating storage. **Gold (`analytics` tables, Box `11`)** materializes indexed business marts (`dim_pair`, `fact_trades`, `agg_hourly_ohlc`, `agg_daily_volume`, `reconciliation`) ready for low-latency Django reads.
- **Code Anchor:** `dbt/dbt_project.yml:9-14`, `dbt/models/staging/stg_trades.sql:1-23`, `dbt/models/marts/fact_trades.sql:1-21`.
- **Likely Follow-Up:** *Why store Silver as SQL views (`+materialized: view`) instead of physical tables?* -> **Hint:** Zero extra storage copy on `raw_trades`; physical materialization happens once downstream in indexed Gold tables.

### `Q005` · *Senior* — Why does Django read Bronze `public.raw_trades` directly (`Arrow N`) in addition to Gold `analytics.*` (`Arrow O`)?

- **Spoken Answer:** Our dbt transformation DAG (`Box 8`) runs when triggered by `@daily` `daily_candles` or manually (`schedule=None`). If Live Stream only read Gold `analytics.agg_hourly_ohlc`, live UI curves would appear frozen all day `[Inferred]`. Instead, `services.get_live_stream_snapshot` queries the latest 60 rows straight from `public.raw_trades` (where `consumer.py` commits every trade immediately under `CONSUMER_BATCH_SIZE=1`) and falls back to live Coinbase REST Spot (`/products/<pair>/ticker`) if the stream is older than 120 seconds.
- **Code Anchor:** `dashboard/lakehouse/services.py:280-291`, `dashboard/lakehouse/services.py:366-395`, `dashboard/lakehouse/repository.py:260-278`.
- **Likely Follow-Up:** *What subtle UI inconsistency does that hybrid path introduce?* -> **Hint:** Live price cards update sub-second/from Coinbase Spot, whereas `Recent Streamed Trades` (`fact_trades`) and `Market Overview` table prices reflect the last `dbt run`.

### `Q006` · *Mid* — Describe your Lambda-like vs Kappa-like topology: how do the batch and streaming paths meet?

- **Spoken Answer:** They converge downstream inside dbt Gold (`Box 11`, `reconciliation.sql`). The speed layer streams real-time trades via Kafka into `raw_trades` -> `stg_trades` -> `agg_hourly_ohlc`/`fact_trades`; the batch layer fetches daily 24h Coinbase candles via Airflow into `raw_candles` -> `stg_candles`. `reconciliation.sql` aggregates `stg_trades` by `(product_id, day)` and `LEFT JOIN` queries against `stg_candles` check completeness, surfacing discrepancies in `Pipeline & QA` and Prometheus `/metrics/`.
- **Code Anchor:** `dbt/models/marts/reconciliation.sql:1-35`, `airflow/dags/daily_candles_dag.py:58-91`.
- **Likely Follow-Up:** *Is this strict Lambda architecture?* -> **Hint:** Technically Batch (`official`) serves both historical backfill and ground-truth audit rather than purely serving stale historical views while speed handles live ticks.

### `Q007` · *Senior* — Where are all the state stores in the system, and why keep `airflow-db` separate from `warehouse`?

- **Spoken Answer:** There are four persistent/semi-persistent state layers: (1) Kafka log storage (`trades.raw` topic + `__consumer_offsets`, `Box 4`), (2) `warehouse` PostgreSQL (`public.*` + `analytics.*` + Django auth/session tables, `Boxes 9`–`11`), (3) `airflow-db` PostgreSQL metadata DB (`Box 7`), and (4) in-process `_FX_CACHE` inside Gunicorn/Django memory (`dashboard/lakehouse/currency.py:42-45`). Keeping `airflow-db` in its own container prevents Airflow scheduler metadata tables and migration locks from polluting analytics schemas or colliding during `warehouse` maintenance (`docker-compose.yml:36-49`).
- **Code Anchor:** `docker-compose.yml:18-49`, `dashboard/lakehouse/currency.py:42-45`.
- **Likely Follow-Up:** *Where do Django's `auth_user` and session tables live?* -> **Hint:** Inside `warehouse` Postgres (default schema `public`), created by `python manage.py migrate` in `dashboard/Dockerfile:18`.

### `Q008` · *Senior* — How would you scale this architecture if trade volume increased 100× (say 5,000+ trades/sec)?

- **Spoken Answer:** Five targeted changes already seeded by our design (`README.md:154-156`, `ingestion/settings.py:28-33`): (1) Switch `WS_MODE=per_pair` or shard across multiple producer processes partitioned by `product_id`, (2) Use partitioned Kafka topics keyed by `product_id` with multiple `trade-loader` consumer instances (`confluent-kafka` C client) and set `CONSUMER_BATCH_SIZE=500` or `COPY` bulk loads instead of row-by-row inserts, (3) Replace full-table dbt scans on `stg_trades` with dbt **incremental** materialization partitioned by `trade_date` + PostgreSQL range partitioning or ClickHouse/Snowflake, (4) Replace HTTP polling `/api/live/` with Redis + Django Channels WebSockets, and (5) Share `_FX_CACHE` in Redis rather than per-Gunicorn-worker memory.
- **Code Anchor:** `ingestion/settings.py:28-33`, `ingestion/producer.py:49-55`, `README.md:154-156`.
- **Likely Follow-Up:** *Which component becomes the bottleneck FIRST today before changing code?* -> **Hint:** Default `CONSUMER_BATCH_SIZE=1` per-trade Postgres commits (`ingestion/consumer.py:89-93`, noted in `CORRECTIONS.md:131`).

### `Q009` · *Mid* — How did the architecture evolve from the project's early draft to the current codebase?

- **Spoken Answer:** Originally (`commit 30d5c3e` and early `CORRECTIONS.md` draft notes), the dashboard was a prototype Streamlit app using `pandas.read_sql` + SQLAlchemy (`CORRECTIONS.md:38-64`), without modular repository services, multi-currency FX conversion, Prometheus `/metrics/`, custom Airflow failure alerts, or composite dbt `post_hook` indexes. Across 13 commits, it evolved into Django 6 with SOLID layers (`repository.py`, `services.py`, `currency.py`), multi-pair FX comparison, `SequenceTracker`, graceful `SIGTERM` flushing, dbt `post_hook` indexing, Gunicorn + WhiteNoise serving, and GitHub Actions CI.
- **Code Anchor:** `CORRECTIONS.md:38-64`, `stage-01.5-architecture-sync.md` (git diff summary `61 files changed, +4955 / -34 lines`).
- **Likely Follow-Up:** *Why mention Streamlit migration in an interview?* -> **Hint:** Demonstrates iterative refinement toward testability, security (`ALLOWED_COUNT_TABLES`), parameterized SQL, and clean API separation (`README.md:141`).

### `Q010` · *Mid* — How are configuration and secrets handled across local `.venv`, Docker Compose, dbt, and Airflow?

- **Spoken Answer:** `.env.example` documents 15 environment variables (`PG_*`, `KAFKA_BOOTSTRAP_SERVERS`, `CRYPTO_PAIRS`, `WS_MODE`, `PRODUCER_*`, `CONSUMER_BATCH_SIZE`, `ALERT_WEBHOOK_URL`, `DJANGO_*`). Host Python workers load root `.env` explicitly via `python-dotenv` (`ingestion/settings.py:6`, `dashboard/config/settings.py:9`), Docker Compose injects defaults and overrides `PG_HOST` cleanly via `${AIRFLOW_PG_HOST:-host.docker.internal}` and `${WEB_PG_HOST:-host.docker.internal}` (`docker-compose.yml:68`, `docker-compose.yml:97`), and dbt reads `env_var(...)` safely in `dbt/profiles.yml:6-10`. Secrets like `.env` are gitignored (`.gitignore`), though in cloud production secrets would come from AWS Secrets Manager / Vault rather than `.env` files (`README.md:156`).
- **Code Anchor:** `.env.example:1-15`, `docker-compose.yml:68-105`, `dbt/profiles.yml:6-10`.
- **Likely Follow-Up:** *Why use `AIRFLOW_PG_HOST` / `WEB_PG_HOST` separately from `PG_HOST`?* -> **Hint:** Host `.venv` uses `PG_HOST=localhost` (`ingestion/db.py:13`), while Linux containers need `host.docker.internal` to reach host Postgres `:5432`.

### `Q011` · *Junior* — Why isn't `ingestion/` packaged inside Docker Compose alongside `kafka` and `airflow`?

- **Spoken Answer:** `README.md:91-95` runs `producer.py` and `consumer.py` directly inside the host `.venv` so developers can watch real-time trade logs directly in terminals, tweak `WS_MODE`/`CRYPTO_PAIRS`, and stop with `Ctrl+C` (`SIGINT`) cleanly without image rebuilds `[From commits/docs] + [Inferred]`. Meanwhile `KAFKA_ADVERTISED_LISTENERS` advertises `localhost:9092` specifically for host clients (`docker-compose.yml:11`). For cloud hosting, containerizing them with `restart: unless-stopped` is straightforward.
- **Code Anchor:** `README.md:91-95`, `docker-compose.yml:11`, `docs/USER_GUIDE.md:87-102`.
- **Likely Follow-Up:** *If you moved `producer.py` inside a Docker container, what Kafka setting breaks unless updated?* -> **Hint:** `consumer.py`/`producer.py` inside Docker would need `KAFKA_BOOTSTRAP_SERVERS=kafka:9092` and an internal Docker listener on Kafka instead of `localhost:9092`.

### `Q012` · *Senior* — How are cross-service contracts validated across layers?

- **Spoken Answer:** Four layered gates protect interfaces cleanly: (1) At WebSocket/Kafka boundaries, `handle_trade_message` filters non-`match` frames and `parse_trade_record` validates integer/float casts before touching Postgres (`ingestion/producer.py:88`, `ingestion/consumer.py:47-57`); (2) At database ingress, `dbt source freshness` (`dbt/models/staging/sources.yml:9-15`) warns/errors on stale ingestion; (3) In SQL modeling, `dbt/models/schema.yml:1-46` runs 13 automated `unique`, `not_null`, and `accepted_values` tests; and (4) At Django serving, query helpers validate inputs against allowlists (`dashboard/lakehouse/views.py:7-40`, `dashboard/lakehouse/repository.py:9-30`) while CI enforces `ruff`, `ingestion/tests.py`, and `dashboard/lakehouse/tests.py`.
- **Code Anchor:** `dbt/models/schema.yml:1-46`, `dbt/models/staging/sources.yml:1-15`, `ingestion/tests.py:1-100`.
- **Likely Follow-Up:** *Wait — what is inside `quality/expectations/`?* -> **Hint:** Currently just `.gitkeep` (an empty placeholder, `interview-guide/stage-00-recon-and-plan.md:79`); data quality today runs via dbt schema tests + `reconciliation.sql`.

---

## Category 2: Streaming Ingestion, WebSockets & Kafka (`Q013`–`Q024`)

### `Q013` · *Junior* — Why use Coinbase WebSocket (`wss://`) for live trades instead of polling Coinbase REST every second?

- **Spoken Answer:** HTTP polling hits rate limits quickly across 9 trading pairs and creates gaps or duplicate polls between intervals. WebSocket holds one persistent full-duplex TCP connection open (`websocket-client`, `ingestion/producer.py:150`) and subscribes to `"channels": ["matches"]` (`:69-77`), receiving every single executed market trade pushed immediately in milliseconds.
- **Code Anchor:** `ingestion/producer.py:69-77`, `ingestion/producer.py:140-157`.
- **Likely Follow-Up:** *Why subscribe to `"matches"` specifically instead of `"ticker"` or `"level2"`?* -> **Hint:** `"matches"` streams actual executed fills (`trade_id`, `size`, `price`, `side`), avoiding massive L2 orderbook quote noise (`CORRECTIONS.md:125`).

### `Q014` · *Mid* — How does `WS_MODE=single` vs `WS_MODE=per_pair` work inside `producer.py`?

- **Spoken Answer:** `build_pair_groups(PAIRS, mode=WS_MODE)` (`ingestion/producer.py:49-55`) checks `WS_MODE`: `"single"` wraps all pairs into `[[pair1, pair2, ...]]` (1 WebSocket thread); `"per_pair"` splits into `[[pair1], [pair2], ...]` spawning 9 daemon worker threads inside `main()` (`:177-186`). All threads share one thread-safe `KafkaProducer` instance and one `SequenceTracker` protected by `threading.Lock()`.
- **Code Anchor:** `ingestion/settings.py:28`, `ingestion/producer.py:49-55`, `ingestion/producer.py:177-186`.
- **Likely Follow-Up:** *When would you switch from `single` to `per_pair`?* -> **Hint:** During volatile high-volume spikes where one hot pair's frame processing could delay pings or buffer reads for slower pairs (`docs/USER_GUIDE.md:104`).

### `Q015` · *Senior* — Explain `SequenceTracker.observe()` line by line and what `gap` values mean.

- **Spoken Answer:** Each product maintains its highest observed integer sequence inside `self._last_sequence` guarded by `self._lock` (`ingestion/producer.py:34-46`). On the first frame (`prev is None`), it stores `seq` and returns `0`. Afterward it computes `seq - prev - 1` and updates the watermark to `max(prev, seq)`. Returning `0` means exact sequential continuity; `> 0` logs a sequence gap warning (`Sequence gap of N`); `< 0` logs an out-of-order or duplicate sequence warning (`:93-105`), without corrupting `prev` downward.
- **Code Anchor:** `ingestion/producer.py:29-46`, `ingestion/producer.py:92-105`, `ingestion/tests.py:23-30`.
- **Likely Follow-Up:** *Notice you only subscribe to `"matches"`, yet Coinbase exchange sequences increment across order-book updates too — what happens?* -> **Hint:** Normal gaps >0 log warnings cleanly without halting the socket, so `SequenceTracker` catches sustained drops without false outages `[Inferred]`.

### `Q016` · *Mid* — How does `producer.py` detect half-open dead WebSockets and reconnect automatically?

- **Spoken Answer:** Inside `run_worker`, `ws.run_forever(ping_interval=20, ping_timeout=10)` (`ingestion/producer.py:150`) sends WebSocket ping control frames every 20 seconds and fails the socket if no pong returns within 10 seconds. Whenever `run_forever` exits (error, disconnect, or ping timeout), `on_error` logs cleanly without raising out of the `while not stop_event.is_set()` loop (`:140-157`), waits 5 seconds cleanly via `stop_event.wait(5)`, and reconnects + re-subscribes inside `on_open`.
- **Code Anchor:** `ingestion/producer.py:121-157`.
- **Likely Follow-Up:** *Why use `stop_event.wait(5)` instead of `time.sleep(5)`?* -> **Hint:** `stop_event.set()` breaks the sleep immediately during shutdown instead of waiting out 5 seconds.

### `Q017` · *Senior* — Walk through how `SIGINT` / `SIGTERM` shuts down `producer.py` cleanly without losing buffered Kafka messages or hanging.

- **Spoken Answer:** Signal handlers register `_request_shutdown` (`ingestion/producer.py:169-175`), which calls `stop_event.set()`. Once the main loop exits, the `finally:` block (`:193-200`) proactively closes every socket in `active_sockets.copy()` — critical because quiet pairs (like `BTC-GBP`) would otherwise stay blocked in `ws.run_forever()` until the next trade or 20s ping! Then it calls `thread.join(timeout=3)` on each worker thread, calls `producer.flush()` to drain async Kafka buffers to the broker, and calls `producer.close()`.
- **Code Anchor:** `ingestion/producer.py:169-200`.
- **Likely Follow-Up:** *Why iterate over `active_sockets.copy()` rather than `active_sockets` directly?* -> **Hint:** Closing `ws` lets worker `finally:` blocks call `active_sockets.remove(ws)` concurrently; mutating a list while iterating raises/skips items!

### `Q018` · *Mid* — Why set `acks=all` and `retries=5` on `KafkaProducer` (`ingestion/settings.py:31-32`)?

- **Spoken Answer:** `PRODUCER_ACKS` defaults to `"all"` (`ingestion/producer.py:58-66`), meaning the Kafka broker waits until the partition leader and all in-sync replicas (`ISR`) flush the record before acknowledging `producer.send()`, and `retries=5` retries transient network or leader-election glitches automatically. Even though our local Compose runs 1 broker (`KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1`), baking `acks=all` + `retries=5` into config prepares the code identically for multi-broker production clusters (`README.md:150`, `README.md:155`).
- **Code Anchor:** `ingestion/settings.py:31-32`, `ingestion/producer.py:58-66`.
- **Likely Follow-Up:** *What does line `:60` do: `int(PRODUCER_ACKS) if PRODUCER_ACKS.isdigit() else PRODUCER_ACKS`?* -> **Hint:** `kafka-python` accepts `"all"` as a string OR `0`/`1` strictly as `int` — passing string `"1"` fails validation!

### `Q019` · *Mid* — Why put Apache Kafka in between `producer.py` and `consumer.py` when both write to localhost Postgres anyway?

- **Spoken Answer:** Kafka acts as a durable shock absorber (`Box 4`). If PostgreSQL restarts for maintenance, locks during heavy backfills, or `consumer.py` crashes and restarts (`README.md:18`, `README.md:140`), `producer.py` continues recording every Coinbase live tick safely into Kafka's disk log without dropping market history. When `consumer.py` comes back, Kafka replays cleanly from its last committed offset in group `trade-loader`.
- **Code Anchor:** `ingestion/consumer.py:60-68`, `docker-compose.yml:2-16`.
- **Likely Follow-Up:** *Wait — how long does Kafka keep unconsumed messages by default?* -> **Hint:** Standard Kafka broker defaults are `7 days` (`log.retention.hours=168`), unless customized via broker env vars.

### `Q020` · *Mid* — Explain what `auto_offset_reset="earliest"` and `group_id="trade-loader"` do in `consumer.py`.

- **Spoken Answer:** `group_id="trade-loader"` (`ingestion/consumer.py:67`) tells Kafka to track this consumer's progress in `__consumer_offsets` under that group name. When `"trade-loader"` starts for the **very first time** with no saved offset yet, `auto_offset_reset="earliest"` (`:66`) rewinds to offset `0` so no trades published while Postgres/consumer were booting get skipped. On subsequent restarts, it resumes right from the last committed offset! Adding a second consumer with a *different* `group_id` lets an analytics engine read the same `trades.raw` topic independently.
- **Code Anchor:** `ingestion/consumer.py:60-68`.
- **Likely Follow-Up:** *Does `auto_offset_reset="earliest"` replay offset `0` on every restart?* -> **Hint:** No! Only when Kafka has no committed offset for that `group_id` (or when committed offsets expire).

### `Q021` · *Senior* — How does `ingestion/consumer.py` handle poison-pill messages and uncommitted trailing trades on shutdown?

- **Spoken Answer:** Every message passes through `parse_trade_record(msg.value)` (`ingestion/consumer.py:47-57`) which validates and casts types (`int`, `str`, `float`) before executing SQL. If a corrupt message throws `(KeyError, TypeError, ValueError)`, lines `:85-87` log a warning and `continue` cleanly without crashing the pipeline or rolling back committed work. Second, if the user hits `Ctrl+C` (`KeyboardInterrupt`) while `pending > 0` (`pending < BATCH_COMMIT_SIZE`), the `finally:` block (`:98-101`) runs `conn.commit()` before closing both `consumer` and `conn`.
- **Code Anchor:** `ingestion/consumer.py:47-57`, `ingestion/consumer.py:83-101`, `ingestion/tests.py:57-75`.
- **Likely Follow-Up:** *What happens if the consumer crashes mid-batch after `kafka-python` auto-committed offsets, or crashes right after DB commit BEFORE offset commit?* -> **Hint:** Auto-commit before DB commit can lose uncommitted rows; DB commit before auto-commit replays duplicates — which is why we deduplicate via `ROW_NUMBER()` in `stg_trades.sql` (`CORRECTIONS.md:132`).

### `Q022` · *Mid* — Why default `CONSUMER_BATCH_SIZE` to `1` in `.env.example`, and what changes when you set it to `100`?

- **Spoken Answer:** `BATCH_COMMIT_SIZE` (`ingestion/settings.py:33`, default `1` in `.env.example:11`) causes `ingestion/consumer.py:91-93` to execute `conn.commit()` on every single trade. We default to `1` so trades show up immediately in `public.raw_trades` for real-time Live Stream / Overview UI responsiveness `[Inferred]`, knowing `CORRECTIONS.md:131` flags per-row commits as a throughput ceiling. Raising `CONSUMER_BATCH_SIZE=100` slashes `fsync` transaction overhead ~100× at high volume at the cost of holding uncommitted rows invisible for up to 100 trades.
- **Code Anchor:** `.env.example:11`, `ingestion/settings.py:33`, `ingestion/consumer.py:89-99`, `CORRECTIONS.md:131`.
- **Likely Follow-Up:** *If volume slows down overnight (1 trade/minute) with `CONSUMER_BATCH_SIZE=100`, how would you keep trades visible?* -> **Hint:** Add a time-based flush trigger (e.g., commit whenever `pending >= batch_size OR elapsed >= 2s`).

### `Q023` · *Mid* — Why is `KAFKA_LISTENERS` split into `PLAINTEXT://:9092` and `CONTROLLER://:9093` in `docker-compose.yml`?

- **Spoken Answer:** Apache Kafka `3.8.0` runs in **KRaft mode** (`KAFKA_PROCESS_ROLES: broker,controller`, `docker-compose.yml:9`) with zero external ZooKeeper. Brokers exchange internal Raft quorum metadata over port `9093` (`CONTROLLER://:9093`, voter `1@kafka:9093`), while client producers and consumers produce/fetch topic partitions over port `9092` (`PLAINTEXT`), advertised to host scripts as `PLAINTEXT://localhost:9092` (`:10-15`).
- **Code Anchor:** `docker-compose.yml:7-16`.
- **Likely Follow-Up:** *What happens if `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR` wasn't set to `1` on a single-broker local container?* -> **Hint:** Kafka's default replication factor of `3` for `__consumer_offsets` fails consumer group creation on a 1-node cluster!

### `Q024` · *Junior* — Why does `ingestion/producer.py:13` set `sys.path.append(str(Path(__file__).resolve().parent))` instead of relative imports?

- **Spoken Answer:** Both `ingestion/producer.py:11` and `ingestion/consumer.py:8` are launched as standalone CLI scripts (`python ingestion/producer.py`) rather than `python -m ingestion.producer`. When Python runs a file by path, `sys.path[0]` is `ingestion/`, whereas `unittest discover -s ingestion` or IDE debuggers from repo root might otherwise struggle to resolve `from settings import ...` consistently without an installed package `[Inferred]`.
- **Code Anchor:** `ingestion/producer.py:11-12`, `ingestion/consumer.py:8-10`, `ingestion/tests.py:7-10`.
- **Likely Follow-Up:** *Wait — `sys.path` import order: why did `pyproject.toml` only configure `airflow` and `alerting`, not `ingestion`?* -> **Hint:** Ruff runs from repo root checking `ingestion/`, where `settings` isn't stdlib, whereas `import alerting` inside `airflow/dags/` matches a top-level file inside a subdirectory requiring `known-first-party = ["alerting"]`.

---

## Category 3: Batch Orchestration, Airflow & Alerting (`Q025`–`Q036`)

### `Q025` · *Mid* — Walk through how `daily_candles` extracts candles and why line `:66` unpacks fields in an unusual order.

- **Spoken Answer:** `daily_candles_dag.py` executes `fetch_and_load` once a day (`@daily`, `:97`). It ensures `public.raw_candles` and its index exist (`:25-38`), loops through `PAIRS` using a pooled `requests.Session()` hitting `.../candles?granularity=86400` (`:60`), and unpacks `[ts, low, high, open_, close, volume]` (`:66`). As verified in `CORRECTIONS.md:121`, Coinbase Exchange deliberately returns **`low, high, open, close`** — NOT standard OHLC order! Getting that tuple order exact prevents swapping daily lows and opens `[From commits/docs]`.
- **Code Anchor:** `airflow/dags/daily_candles_dag.py:58-91`, `CORRECTIONS.md:121`.
- **Likely Follow-Up:** *How does it avoid hitting Coinbase API rate limits across 9 pairs?* -> **Hint:** `time.sleep(1)` between pair requests (`:89`) plus Airflow `retries: 2`, `retry_delay: timedelta(minutes=5)` (`:101-102`).

### `Q026` · *Mid* — Why does `daily_candles_dag.py` use `psycopg2.extras.execute_values` with `to_timestamp(%s)` instead of `cur.execute()` in a loop?

- **Spoken Answer:** Coinbase returns ~300–350 daily rows per pair (~3,150 total rows across 9 pairs per run). Executing 3,150 round-trip SQL `INSERT` queries wastes network latency. `execute_values` (`airflow/dags/daily_candles_dag.py:81-86`) bundles all tuples for one pair into a single multi-value `INSERT ... VALUES (...), (...)` SQL round-trip, converting raw Unix integer epoch timestamps (`ts`) directly inside PostgreSQL via `template="(%s, to_timestamp(%s), %s, %s, %s, %s, %s)"`.
- **Code Anchor:** `airflow/dags/daily_candles_dag.py:40-44`, `airflow/dags/daily_candles_dag.py:81-87`.
- **Likely Follow-Up:** *Why commit after every pair (`:87`) rather than once after all 9 pairs?* -> **Hint:** Isolates failures cleanly — if pair #7 times out, pairs #1–#6 stay loaded and idempotent `stg_candles` deduplicates re-inserts on retry.

### `Q027` · *Mid* — Explain why `daily_candles` inserts duplicate historical candles every day instead of doing `ON CONFLICT DO UPDATE` upserts.

- **Spoken Answer:** Keeping `raw_candles` strictly append-only fits our ELT design (`CORRECTIONS.md:124`) `[From commits/docs]`. Coinbase's `/candles` endpoint returns the trailing ~300–350 days without requiring start/end cursors, so appending snapshots preserves ingestion timestamps (`ingested_at`) and lets Silver `stg_candles` select the latest snapshot for any `(product_id, day)` using `ROW_NUMBER() OVER (PARTITION BY product_id, cast(candle_time as date) ORDER BY ingested_at DESC)` (`dbt/models/staging/stg_candles.sql:7-10`). That naturally handles intraday partial candle updates on today's date (`2026-12-02`) as later DAG runs fetch updated volume/close values!
- **Code Anchor:** `airflow/dags/daily_candles_dag.py:40-44`, `dbt/models/staging/stg_candles.sql:4-23`, `CORRECTIONS.md:124`.
- **Likely Follow-Up:** *What happens if `daily_candles` runs every day for 5 years to `public.raw_candles` size?* -> **Hint:** 350 × 9 × 1,825 = ~5.7M rows (~a few hundred MB in Postgres), though adding a `UNIQUE` upsert or incremental retention purge is an easy optimization later.

### `Q028` · *Mid* — How do `daily_candles` and `dbt_transform` coordinate, and why aren't both scheduled by cron?

- **Spoken Answer:** `daily_candles` runs on `schedule="@daily"` (`airflow/dags/daily_candles_dag.py:97`) and ends with a `TriggerDagRunOperator` (`:111-114`) targeting `dag_id="dbt_transform"`. Meanwhile `airflow/dags/dbt_run_dag.py:11` sets `schedule=None`. This event-driven handoff (`Arrow G`) guarantees `dbt run` never fires blindly on a fixed clock before candle extraction finishes, while still allowing operators to trigger `dbt_transform` manually on demand cleanly without re-calling Coinbase REST (`[Inferred]`).
- **Code Anchor:** `airflow/dags/daily_candles_dag.py:94-115`, `airflow/dags/dbt_run_dag.py:8-29`.
- **Likely Follow-Up:** *What happens if `fetch_and_load_candles` fails after retries?* -> **Hint:** `load_candles >> trigger_dbt` blocks downstream execution so `dbt_transform` does not run on partial failures, and `on_failure_callback=notify_failure` fires!

### `Q029` · *Junior* — What do `catchup=False` and `is_paused_upon_creation=False` do on both Airflow DAGs?

- **Spoken Answer:** Since both DAGs set `start_date=datetime(2026, 1, 1)`, `catchup=False` prevents Airflow from flooding the queue on day one with dozens/hundreds of retroactive daily backfill runs for past dates where Coinbase's `/candles` endpoint would return the exact same trailing 350-day window anyway (`airflow/dags/daily_candles_dag.py:98`). And `is_paused_upon_creation=False` (`:99`) means a fresh `docker compose up` activates both DAGs immediately without needing manual toggle clicks in `localhost:8080`.
- **Code Anchor:** `airflow/dags/daily_candles_dag.py:96-99`, `airflow/dags/dbt_run_dag.py:10-13`.
- **Likely Follow-Up:** *When would `catchup=True` actually be needed?* -> **Hint:** When an upstream API supports partitioned historical `ds` execution dates (`?start=...&end=...`) and you intentionally want reproducible historical backfills.

### `Q030` · *Mid* — How can Airflow's `BashOperator` execute `dbt run` inside the `apache/airflow:2.9.0` container?

- **Spoken Answer:** Official Airflow images don't ship `dbt-postgres`, so we extended the base image in `airflow/Dockerfile:1-3` with `RUN pip install --no-cache-dir "dbt-postgres>=1.8,<2"`, and bind-mounted `./dbt:/opt/airflow/dbt` inside `docker-compose.yml:77`. Then `airflow/dags/dbt_run_dag.py:21-28` executes `cd /opt/airflow/dbt && dbt run --profiles-dir .` followed by `dbt test --profiles-dir .` reading host Postgres via `AIRFLOW_PG_HOST` (`host.docker.internal:5432`).
- **Code Anchor:** `airflow/Dockerfile:1-3`, `docker-compose.yml:68-77`, `airflow/dags/dbt_run_dag.py:21-29`.
- **Likely Follow-Up:** *What if `./airflow/dags` or `./dbt` wasn't bind-mounted cleanly into Airflow?* -> **Hint:** `cd /opt/airflow/dbt` would fail with exit code 2 on missing `dbt_project.yml` or edits on host wouldn't reach the container without rebuilding.

### `Q031` · *Senior* — Explain `alerting.py`: how does it prevent Airflow log leaks while handling missing/failing webhooks?

- **Spoken Answer:** Every DAG default passes `"on_failure_callback": notify_failure` (`airflow/dags/daily_candles_dag.py:103`, `airflow/dags/dbt_run_dag.py:17`). If `ALERT_WEBHOOK_URL` is blank or unset, `notify_failure` (`airflow/dags/alerting.py:24-35`) returns silently without failing local runs. If configured, `build_failure_payload` (`:9-21`) constructs a clean `{"text": "..."}` summary (`dag`, `task`, `run`, `error`) and sends `requests.post(..., timeout=5)`. Crucially, on `RequestException`, line `:35` logs ONLY `type(exc).__name__` — never `str(exc)` — because HTTP exception strings frequently embed the webhook URL and secret token (`airflow/dags/alerting.py:34`) `[From commits/docs]`!
- **Code Anchor:** `airflow/dags/alerting.py:9-35`, `ingestion/tests.py:83-96`.
- **Likely Follow-Up:** *What happens if `timeout=5` wasn't set on `requests.post`?* -> **Hint:** A stalled external Slack/PagerDuty endpoint could hang the Airflow task/callback thread indefinitely!

### `Q032` · *Mid* — Why does `docker-compose.yml` use `airflow db migrate` + `(airflow users create ... || true)` instead of `airflow db init`?

- **Spoken Answer:** As documented in `CORRECTIONS.md:87-111` `[From commits/docs]`, `airflow db init` was deprecated in Airflow 2.9 in favor of `airflow db migrate`. Wrapping `airflow users create ... || true` (`docker-compose.yml:78-83`) ensures first container startup creates deterministic login credentials (`airflow`/`airflow`), while restarts remain idempotent instead of crashing when the `Admin` user already exists in `airflow-db`.
- **Code Anchor:** `docker-compose.yml:78-83`, `CORRECTIONS.md:95-111`.
- **Likely Follow-Up:** *Why use `LocalExecutor` here?* -> **Hint:** Allows multiple tasks (`dbt`, `daily_candles`, manual runs) to execute concurrently against `postgres:16` `airflow-db`, unlike Airflow's sequential SQLite default (`docker-compose.yml:65-66`).

### `Q033` · *Mid* — Why does `daily_candles_dag.py` fetch `PG_HOST` default `"warehouse"` while `docker-compose.yml` overrides `PG_HOST: ${AIRFLOW_PG_HOST:-host.docker.internal}`?

- **Spoken Answer:** If someone runs the pure Docker Compose profile (`--profile docker-postgres`), the warehouse Postgres service lives on Docker DNS hostname `warehouse` (`docker-compose.yml:18-20`). On a workstation already running host PostgreSQL on `:5432`, leaving `AIRFLOW_PG_HOST` unset defaults `PG_HOST` inside the container to `host.docker.internal` (`:68`) so Airflow reaches host Postgres seamlessly.
- **Code Anchor:** `airflow/dags/daily_candles_dag.py:47-55`, `docker-compose.yml:18-20`, `docker-compose.yml:68`.
- **Likely Follow-Up:** *How do host `.venv` dbt commands reach the exact same warehouse?* -> **Hint:** `.env` sets `PG_HOST=localhost` (`ingestion/db.py:13`, `dbt/profiles.yml:6`).

### `Q034` · *Junior* — What is a DAG dependency chain (`>>`), and what happens in `dbt_run_dag.py` if `dbt_run` passes 8 models and crashes on model 9?

- **Spoken Answer:** `dbt_run >> dbt_test` (`airflow/dags/dbt_run_dag.py:29`) means `dbt_test` only starts after `dbt_run` exits `0`. If model 9 fails inside `dbt run`, `dbt_run` returns non-zero, `dbt_test` is skipped (`upstream_failed`), Airflow retries `dbt_run` once after 2 minutes (`:15-16`), and fires `notify_failure` (`Arrow S` -> `Box 15`) while leaving previously passed mart views/tables inspectable.
- **Code Anchor:** `airflow/dags/dbt_run_dag.py:14-29`.
- **Likely Follow-Up:** *Does Airflow cache old state across retries?* -> **Hint:** `dbt run` overwrites models cleanly idempotently on retry.

### `Q035` · *Mid* — How did you resolve Ruff import-sorting conflicts (`isort`) inside `airflow/dags/*.py` (`pyproject.toml`)?

- **Spoken Answer:** CI runs `ruff check ingestion airflow dashboard` without installing Apache Airflow into the lightweight CI runner environment (because Airflow pulls dozens of heavy transitive dependencies). Without guidance, Ruff flags `import alerting` vs `from airflow import DAG` inconsistently across repo root vs `airflow/dags/`. Adding `known-third-party = ["airflow"]` and `known-first-party = ["alerting"]` inside `pyproject.toml:1-3` (`commit 4a966ee`) keeps import grouping deterministic everywhere `[From commits/docs]`.
- **Code Anchor:** `pyproject.toml:1-3`, `.github/workflows/ci.yml:18-20`, `airflow/dags/daily_candles_dag.py:7-12`.
- **Likely Follow-Up:** *Why not install `apache-airflow` in `requirements.txt` so CI executes the DAG imports directly?* -> **Hint:** Installing Airflow breaks/bloats lightweight Python environments with strict constraints; keeping Airflow isolated inside `airflow/Dockerfile` makes host & CI setups fast (`requirements.txt:1-10`).

### `Q036` · *Senior* — If `dbt_transform` runs automatically every day, why could `Pipeline & QA` still show `DIVERGENT` for today's live date?

- **Spoken Answer:** Look at our live screenshot (`04-pipeline-qa.png`): `2026-12-02` shows `DIVERGENT` (`-99.28%` on `BTC-USD`) because Coinbase's `official_volume` represents the *entire* exchange across 24 UTC hours (`3,073.72` BTC so far), whereas our local `producer.py` only captured trades during the minutes/hours it was running (`22.21` BTC)! `dbt/models/marts/reconciliation.sql:29` flags any discrepancy `> 50%` so partial or interrupted streaming periods stand out immediately.
- **Code Anchor:** `dbt/models/marts/reconciliation.sql:20-35`, `stage-04-ui-to-code-map.md`.
- **Likely Follow-Up:** *How would you distinguish expected "producer wasn't running all day" gaps from true dropped-frame incidents?* -> **Hint:** Add heartbeat coverage metadata (start/end producer timestamps) or reconcile strictly across complete active 1-hour windows rather than partial 24h UTC days!

---

## Category 4: Warehouse Schema, SQL & dbt Modelling (`Q037`–`Q048`)

### `Q037` · *Mid* — Explain the deduplication window function in `dbt/models/staging/stg_trades.sql`.

- **Spoken Answer:** Kafka's at-least-once delivery can write duplicate `trade_id` records to `public.raw_trades`. Inside `dbt/models/staging/stg_trades.sql:4-23`, the `deduped` CTE calculates `row_number() over (partition by trade_id order by ingested_at) as rn`, and the outer `SELECT` keeps strictly `where rn = 1 and price > 0 and size > 0`. That deterministically keeps the first valid arrival per trade ID before downstream marts aggregate prices or volumes (`[From commits/docs: CORRECTIONS.md:132]`).
- **Code Anchor:** `dbt/models/staging/stg_trades.sql:1-23`, `CORRECTIONS.md:132`.
- **Likely Follow-Up:** *Contrast `stg_trades.sql` vs `stg_candles.sql`: why do their `ORDER BY` directions differ (`ASC` vs `DESC`)?* -> **Hint:** Immutable trade IDs match first ingestion (`ingested_at` ASC), whereas mutable daily candles overwrite/refresh today's accumulating OHLCV bar, so `dbt/models/staging/stg_candles.sql:9` orders `ingested_at desc` to keep the newest revision!

### `Q038` · *Senior* — How do you compute `open` and `close` in PostgreSQL without native `FIRST()`/`LAST()` aggregates (`agg_hourly_ohlc.sql`)?

- **Spoken Answer:** PostgreSQL doesn't include built-in `FIRST()` or `LAST()` aggregate functions. In `dbt/models/marts/agg_hourly_ohlc.sql:14`, `dbt/models/marts/agg_hourly_ohlc.sql:17`, we sort prices chronologically inside `array_agg`: `(array_agg(price order by event_time asc))[1] as open` and `(array_agg(price order by event_time desc))[1] as close`, remembering Postgres arrays are **1-indexed** (`[1]`, not `[0]`). Coupled with `max(price)`, `min(price)`, `sum(size)`, and `count(*)`, PostgreSQL computes full OHLCV candlesticks in a single `GROUP BY 1, 2` pass!
- **Code Anchor:** `dbt/models/marts/agg_hourly_ohlc.sql:9-21`, `CORRECTIONS.md:123`.
- **Likely Follow-Up:** *What happens if two trades share the exact same microsecond `event_time`?* -> **Hint:** Add secondary deterministic tiebreaker `order by event_time asc, trade_id asc` so open/close remain 100% deterministic across runs!

### `Q039` · *Mid* — How do dbt `post_hook` indexes work on rebuilt tables, and which queries use them?

- **Spoken Answer:** Because `marts` materialize as `+materialized: table` (`dbt/dbt_project.yml:13-14`), `dbt run` drops and replaces tables each execution, wiping manually created indexes. Using `config(post_hook=["CREATE INDEX IF NOT EXISTS ... ON {{ this }} (...)"])` (`dbt/models/marts/fact_trades.sql:1-7`, `dbt/models/marts/agg_hourly_ohlc.sql:1-7`) recreates `(product_id, event_time DESC)` and `(product_id, hour DESC)` automatically immediately after materializing `{{ this }}`. Both `repository.get_recent_trade_rows` (`ORDER BY event_time DESC LIMIT 18`) and `repository.get_overview_aggregates` (`DISTINCT ON (product_id) ORDER BY product_id, hour DESC`) hit these composite descending indexes directly `[Inferred]`.
- **Code Anchor:** `dbt/models/marts/fact_trades.sql:1-7`, `dbt/models/marts/agg_hourly_ohlc.sql:1-7`, `dashboard/lakehouse/repository.py:243-257`, `dashboard/lakehouse/repository.py:303-312`.
- **Likely Follow-Up:** *Could we also use `CREATE INDEX` in Bronze tables via dbt?* -> **Hint:** Bronze tables aren't rebuilt by dbt, so `ingestion/consumer.py:29-30` and `airflow/dags/daily_candles_dag.py:36-37` create `CREATE INDEX IF NOT EXISTS` directly during table bootstrap.

### `Q040` · *Mid* — Explain `reconciliation.sql`: why `LEFT JOIN` and why `nullif(o.official_volume, 0)`?

- **Spoken Answer:** `official` holds ~350 daily Coinbase candles per pair, while `my_daily` only covers days with streamed trades. Using `official o left join my_daily m` (`dbt/models/marts/reconciliation.sql:32-35`) retains every historical candle day cleanly so `when m.my_volume is null then 'NO_STREAM_DATA'` classifies unstreamed dates rather than dropping them. Inside the divergence ratio (`:28-29`), wrapping `nullif(o.official_volume, 0)` turns zero exchange volume into `NULL` safely so PostgreSQL doesn't raise a `division by zero` SQL error!
- **Code Anchor:** `dbt/models/marts/reconciliation.sql:20-35`.
- **Likely Follow-Up:** *What does `reconciliation.sql` miss if a rogue producer wrote `my_volume` on a day whose official candle hasn't arrived yet?* -> **Hint:** A `LEFT JOIN` from `official` drops future/partial days missing from `official`; switching to `FULL OUTER JOIN` would catch `NO_OFFICIAL_DATA` too `[Inferred]`.

### `Q041` · *Junior* — Why does `dbt/profiles.yml` set `schema: analytics` without custom `+schema` overrides in `dbt_project.yml`?

- **Spoken Answer:** In `dbt/profiles.yml:11`, the target schema is `analytics`, and `dbt/dbt_project.yml:9-14` only specifies `+materialized` (`view` vs `table`), leaving `+schema` unset. As noted in `CORRECTIONS.md:122` `[From commits/docs]`, adding `+schema: analytics` inside `dbt/dbt_project.yml` would cause dbt to concatenate target + custom schemas into `analytics_analytics`. Omitting it puts every staging view and mart table cleanly in `warehouse.analytics.*`, matching Django queries directly (`analytics.fact_trades`, `analytics.stg_candles`).
- **Code Anchor:** `dbt/profiles.yml:11`, `dbt/dbt_project.yml:9-14`, `CORRECTIONS.md:122`.
- **Likely Follow-Up:** *What if you DID want `analytics_staging` vs `analytics_marts` in separate Postgres schemas later?* -> **Hint:** Override dbt's `generate_schema_name` macro alongside `+schema` so schema names don't concatenate target prefixes.

### `Q042` · *Mid* — Describe what all 13 tests in `dbt/models/schema.yml` check (`Box 12`).

- **Spoken Answer:** `dbt/models/schema.yml:1-46` enforces 13 SQL data quality gates whenever `dbt test` runs: (1) on `stg_trades`: `trade_id` must be `unique` and `not_null`, plus `price`, `size`, and `product_id` must be `not_null` (5 checks); (2) on `stg_candles`: `product_id`, `day`, and `volume` must be `not_null` (3 checks); (3) on `dim_pair`: `product_id` must be `unique` and `not_null`, `base_currency` and `quote_currency` `not_null`, and `quote_currency` must match `accepted_values: ["USD", "EUR", "GBP", "USDC", "USDT", "BTC", "ETH"]` (5 checks). Total: **13 tests** catching schema drift, null payloads, or failed dedup immediately.
- **Code Anchor:** `dbt/models/schema.yml:1-46`.
- **Likely Follow-Up:** *Is `unique` tested on `(product_id, day)` in `stg_candles` or `reconciliation`?* -> **Hint:** Built-in dbt `unique` checks single columns; testing composite `(product_id, day)` requires either a concatenated key test or `dbt_utils.unique_combination_of_columns` (Stage 9 weakness!).

### `Q043` · *Mid* — How does `dbt source freshness` (`dbt/models/staging/sources.yml`) measure staleness?

- **Spoken Answer:** Both `raw_trades` and `raw_candles` configure `loaded_at_field: ingested_at` (`dbt/models/staging/sources.yml:6`). Every row auto-stamps `ingested_at TIMESTAMPTZ DEFAULT now()` on Postgres insert (`ingestion/consumer.py:27`, `airflow/dags/daily_candles_dag.py:34`). Running `dbt source freshness --profiles-dir .` queries `MAX(ingested_at)` vs `now()`, warning after `24h` (`raw_trades`) / `48h` (`raw_candles`) and failing with error after `168h` (7 days) (`dbt/models/staging/sources.yml:9-15`).
- **Code Anchor:** `dbt/models/staging/sources.yml:1-15`, `ingestion/consumer.py:27`, `airflow/dags/daily_candles_dag.py:34`.
- **Likely Follow-Up:** *Does `dbt_run_dag.py` execute `dbt source freshness` today?* -> **Hint:** No, `airflow/dags/dbt_run_dag.py:23`, `airflow/dags/dbt_run_dag.py:27` currently runs `dbt run >> dbt test` only (`freshness` is available via CLI / `sources.yml`).

### `Q044` · *Junior* — Why does `dim_pair.sql` `UNION` `stg_trades` and `stg_candles`, and how does `fact_trades` parse currencies?

- **Spoken Answer:** `dbt/models/marts/dim_pair.sql:1-5` runs `SELECT DISTINCT product_id FROM stg_trades UNION SELECT DISTINCT product_id FROM stg_candles` so a trading pair appears in `analytics.dim_pair` (which populates Dashboard dropdowns!) even if only historical batch candles loaded or only WebSocket trades arrived so far. Both `dbt/models/marts/dim_pair.sql:8-9` and `dbt/models/marts/fact_trades.sql:12-13` parse base and quote assets dynamically using Postgres `split_part(product_id, '-', 1)` and `split_part(product_id, '-', 2)`.
- **Code Anchor:** `dbt/models/marts/dim_pair.sql:1-10`, `dbt/models/marts/fact_trades.sql:9-21`.
- **Likely Follow-Up:** *Wait — look closely at `dbt/models/marts/agg_daily_volume.sql:6-7` and `dbt/models/marts/fact_trades.sql:17-18` (`total_value_usd` / `trade_value_usd`): what assumption breaks for `BTC-EUR` or `BTC-GBP`?* -> **Hint:** SQL calculates `size * price` into both `notional_value` AND `trade_value_usd` regardless of quote currency (`BTC-EUR` stores EUR inside `trade_value_usd`), which is why Django `services.py` intentionally converts using `pair_quote_currency(pair)` rather than reading `trade_value_usd` blindly!

### `Q045` · *Senior* — Explain why `stg_trades.sql` checks `price > 0 and size > 0` while `stg_candles.sql` checks `volume >= 0` (`>= 0` vs `> 0`).

- **Spoken Answer:** An individual executed trade (`match` event) cannot legitimately settle with zero price or zero quantity (`dbt/models/staging/stg_trades.sql:22-23` excludes degenerate frames). By contrast, a low-liquidity exchange could theoretically return a valid 24-hour bucket with `volume = 0` (`dbt/models/staging/stg_candles.sql:23` uses `>= 0` rather than `> 0` so zero-volume historical buckets still render without failing `not_null` or shrinking candle series).
- **Code Anchor:** `dbt/models/staging/stg_trades.sql:21-23`, `dbt/models/staging/stg_candles.sql:22-23`.
- **Likely Follow-Up:** *Does `repository.get_raw_trade_points` mirror that exact `price > 0 and size > 0` guard when reading Bronze directly?* -> **Hint:** Yes! `dashboard/lakehouse/repository.py:268-269` adds `AND price > 0 AND size > 0` so un-cleaned live curves don't plot zero-spikes!

### `Q046` · *Mid* — How does dbt build models in the exact right sequence (`stg_trades` before `fact_trades` and `reconciliation`)?

- **Spoken Answer:** Every downstream model references upstream tables strictly via Jinja `{{ source(...) }}` and `{{ ref(...) }}` (`dbt/models/staging/stg_trades.sql:2`, `dbt/models/marts/fact_trades.sql:21`, `dbt/models/marts/reconciliation.sql:8`, `dbt/models/marts/reconciliation.sql:18`). Before executing SQL, dbt parses those Jinja tags to construct a Topological **DAG (Directed Acyclic Graph)**: `source(raw)` -> `stg_*` views -> `dim_pair` / `fact_trades` / `agg_*` / `reconciliation` tables (`threads: 4` in `dbt/profiles.yml:12` runs independent models concurrently!).
- **Code Anchor:** `dbt/profiles.yml:12`, `dbt/models/staging/stg_trades.sql:2`, `dbt/models/marts/reconciliation.sql:8`, `dbt/models/marts/reconciliation.sql:18`.
- **Likely Follow-Up:** *What happens if you hardcode `analytics.stg_trades` instead of `{{ ref('stg_trades') }}`?* -> **Hint:** dbt drops that dependency edge, potentially running `fact_trades` in parallel *before* `stg_trades` exists on a clean database!

### `Q047` · *Senior* — What does `agg_hourly_ohlc` vs `stg_candles` power in the UI, and why keep two separate candlestick tables?

- **Spoken Answer:** `analytics.stg_candles` (`Box 10`) holds **official 24-hour Coinbase exchange candles** (high-liquidity global volume across 350 days), powering Analytics Daily Candles, 14d Overview sparklines, Multi-Pair Performance (`7D`/`30D`/`90D`), and 24h change %. Meanwhile `analytics.agg_hourly_ohlc` (`Box 11`) aggregates **our own ingested `raw_trades` stream** into 1-hour bars, powering the `Hourly OHLC` toggle on Analytics and live Overview close fallback (`dashboard/lakehouse/repository.py:303-312`).
- **Code Anchor:** `dbt/models/staging/stg_candles.sql:1-23`, `dbt/models/marts/agg_hourly_ohlc.sql:11-21`, `dashboard/lakehouse/repository.py:81-94`, `dashboard/lakehouse/repository.py:138-154`.
- **Likely Follow-Up:** *When viewing Hourly OHLC on a freshly started laptop (`07-analytics-hourly-toggle.png`), why were only `2` bars visible?* -> **Hint:** Hourly OHLC strictly buckets the hours when `producer.py` actually ran locally (`2026-11-25 03:30` and `2026-12-02 12:30`), unlike Coinbase's 350-day REST candle backfill!

### `Q048` · *Junior* — What data types did you choose for prices and timestamps in Postgres, and what would you change for institutional trading precision?

- **Spoken Answer:** Bronze tables store `price` and `size` as `DOUBLE PRECISION` (IEEE 754 64-bit binary floating point, `ingestion/consumer.py:24-25`, `airflow/dags/daily_candles_dag.py:29-33`) and timestamps as `TIMESTAMPTZ` (timezone-aware UTC timestamps). `DOUBLE PRECISION` is compact and fast for analytical visualization & volume aggregations; however, for financial accounting/order matching where binary floating-point rounding (`0.1 + 0.2 != 0.3`) is unacceptable, I would migrate columns and Python calculations from `float` to `NUMERIC(20, 8)` / `Decimal` `[Inferred]`.
- **Code Anchor:** `ingestion/consumer.py:24-26`, `airflow/dags/daily_candles_dag.py:28-33`, `dashboard/lakehouse/models.py:32-36`.
- **Likely Follow-Up:** *Why use `TIMESTAMPTZ` instead of `TIMESTAMP` without time zone?* -> **Hint:** Ensures all timestamps store and convert unambiguously relative to UTC across laptop local timezones, Docker containers, and PostgreSQL sessions.

---

## Category 5: Django Backend, APIs, FX & Live Fallback (`Q049`–`Q060`)

### `Q049` · *Mid* — Explain the 3-tier Django module structure (`views.py` -> `services.py` / `currency.py` -> `repository.py`).

- **Spoken Answer:** Following SOLID separation (`commit 26cb2e9`), HTTP handlers in `views.py` only parse query strings (`?pair`, `quote`, `currency`, `days`) and format HTTP/JSON/Prometheus responses; `services.py` + `currency.py` + `market_feed.py` run business orchestration (live freshness checks, USD-pivot FX conversion, percentage normalization, metric formatting); and `repository.py` owns strictly PostgreSQL SQL queries (`fetch_dicts`, `safe_count`). This lets unit tests mock `repository` or `market_feed` cleanly without spinning up Postgres (`dashboard/lakehouse/tests.py:31-79`).
- **Code Anchor:** `dashboard/lakehouse/views.py:1-459`, `dashboard/lakehouse/services.py:1-432`, `dashboard/lakehouse/repository.py:1-339`.
- **Likely Follow-Up:** *Why use raw SQL in `repository.py` instead of Django ORM queries across all views?* -> **Hint:** Expresses Postgres `ROW_NUMBER()`, `DISTINCT ON`, multi-schema queries (`public` + `analytics`), and dbt-owned tables cleanly without Django migrations interfering (`README.md:141`).

### `Q050` · *Mid* — How does `safe_count()` prevent SQL injection even though it interpolates a table name inside an f-string?

- **Spoken Answer:** Standard SQL `%s` bind parameters only work for column *values*, never SQL *identifiers* like table names. In `dashboard/lakehouse/repository.py:9-37`, `safe_count(qualified_table)` enforces an explicit constant allowlist `ALLOWED_COUNT_TABLES = frozenset({"public.raw_trades", "public.raw_candles", "analytics.fact_trades", "analytics.reconciliation"})` and raises `ValueError` for anything else before formatting `SELECT COUNT(*) FROM {qualified_table}`. Plus, every data value filter (`pair`, `limit`) uses strict parameterized tuples (`cursor.execute(sql, params)`).
- **Code Anchor:** `dashboard/lakehouse/repository.py:9-37`.
- **Likely Follow-Up:** *What happens in `get_pairs()` (`dashboard/lakehouse/repository.py:68-78`) when `analytics.dim_pair` doesn't exist yet?* -> **Hint:** `DatabaseError` is caught cleanly so it cascades across `dim_pair -> fact_trades -> reconciliation -> DEFAULT_PAIRS`.

### `Q051` · *Senior* — Explain `get_multi_pair_candle_rows()` (`dashboard/lakehouse/repository.py:157-191`) and what performance bug it solved.

- **Spoken Answer:** Originally, fetching 14-day sparklines or 30-day comparison curves across 9 tracking pairs might fire 9 separate `SELECT ... LIMIT 30` SQL queries per page load (an **N+1 query pattern**). Commit `26cb2e9` replaced that with a single SQL window query using `ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY day DESC) AS rn ... WHERE rn <= %s` (`dashboard/lakehouse/repository.py:167-184`), returning all pairs' ranked slices in one Postgres round-trip `[From commits/docs: commit 26cb2e9] + [Inferred]`.
- **Code Anchor:** `dashboard/lakehouse/repository.py:157-191`, `dashboard/lakehouse/repository.py:97-119`.
- **Likely Follow-Up:** *Look at line `:161` vs `dashboard/lakehouse/tests.py:28-29`: what happens if `pairs=[]` is passed?* -> **Hint:** Early guard `if not pairs: return grouped` prevents invalid empty `WHERE product_id IN ()` SQL syntax errors!

### `Q052` · *Mid* — Explain the layered price overwrite inside `repository.get_overview_aggregates()`.

- **Spoken Answer:** Lines `:290-312` populate `latest_prices` in two stages: first loading each pair's latest official daily candle close via `SELECT DISTINCT ON (product_id) product_id, close FROM analytics.stg_candles ORDER BY product_id, day DESC`, and immediately overwriting any pair that has recent streamed hourly bars via `analytics.agg_hourly_ohlc ... ORDER BY product_id, hour DESC`. That way Overview always shows every tracked currency pair even if some pairs weren't streamed recently, while streamed pairs reflect the latest intraday hour `[Inferred]`.
- **Code Anchor:** `dashboard/lakehouse/repository.py:281-339`.
- **Likely Follow-Up:** *What does PostgreSQL's `DISTINCT ON (product_id)` do that `GROUP BY` cannot do as concisely?* -> **Hint:** `DISTINCT ON` grabs the *entire first row* per partition ordered by `ORDER BY product_id, hour DESC` without needing nested subqueries.

### `Q053` · *Mid* — Walk through `currency.py`: how does USD-pivot math work and why run HTTP fetches outside `_FX_LOCK`?

- **Spoken Answer:** `convert_amount` (`dashboard/lakehouse/currency.py:97-112`) takes `(amount / from_rate) * to_rate` using Coinbase's USD-based rates (`1 USD = X currency`), so any native quote (`EUR`, `GBP`, `USD`) converts cleanly into any target display currency (`INR`, `JPY`, `EUR`, `USD`) without an `N×N` FX table. Meanwhile `get_fx_rates` (`:115-144`) acquires `_FX_LOCK` only briefly to inspect or update the 300-second `time.monotonic()` cache dictionary, releasing the lock *before* running `_FX_SESSION.get(..., timeout=3)` so slow external HTTP responses never stall concurrent threads `[Inferred]`.
- **Code Anchor:** `dashboard/lakehouse/currency.py:42-45`, `dashboard/lakehouse/currency.py:82-144`, `dashboard/lakehouse/tests.py:12-20`.
- **Likely Follow-Up:** *What does `resolve_effective_currency` (`:82-94`) prevent when Coinbase's FX API goes offline?* -> **Hint:** Prevents stamping the user's requested symbol (`₹` or `¥`) onto unconverted USD/EUR numbers by falling back cleanly to `from_currency`!

### `Q054` · *Senior* — Explain the 120-second hybrid fallback inside `services.get_live_stream_snapshot()`.

- **Spoken Answer:** `get_live_stream_snapshot` (`dashboard/lakehouse/services.py:366-395`) takes `source_mode` (`"auto"`, `"postgres"`, `"coinbase"`). Unless forced to `"coinbase"`, it fetches up to 60 recent ticks from `public.raw_trades` (`Arrow N`), checks `_is_recent_timestamp(latest_raw_dt, max_age_seconds=120)` (`:280-291`), and calls `_resolve_latest_tick` (`:318-363`). If `source_mode == "auto"` and Postgres trades are fresh (`<= 120s`), it labels source `"postgres_stream"`; if Postgres is stale (`> 120s`) or empty, it queries live Coinbase REST Spot (`/products/<pair>/ticker`, `Arrow P`) labeled `"coinbase_ticker"`; if Coinbase REST also fails, it gracefully falls back to `"postgres_cached"` rather than erroring out!
- **Code Anchor:** `dashboard/lakehouse/services.py:280-395`, `dashboard/lakehouse/market_feed.py:12-32`, `dashboard/lakehouse/tests.py:31-78`.
- **Likely Follow-Up:** *Why use `time.monotonic()` for FX cache TTL vs `datetime.now(UTC)` for `_is_recent_timestamp`?* -> **Hint:** Cache age (`300s`) measures elapsed duration safely immune to clock shifts (`monotonic()`), whereas comparing wall-clock DB `TIMESTAMPTZ` against real time requires UTC calendar alignment (`datetime.now(UTC)`).

### `Q055` · *Mid* — How do `_parse_int_param` and `_selected_compare_pairs` protect API views from malicious query strings?

- **Spoken Answer:** Users can edit query URLs directly (`?days=abc`, `?days=-500`, `?pair=DROP TABLE`, `?compare=FAKE`). `_selected_pair` (`dashboard/lakehouse/views.py:7-14`) only returns pairs strictly present in `pairs` (`analytics.dim_pair` / `DEFAULT_PAIRS`); `_parse_int_param` (`:31-40`) catches `ValueError` returning safe defaults and clamps bounds (`min(maximum, max(minimum, value))` — e.g., `1..365` days); and `_selected_compare_pairs` (`:52-72`) filters candidates against `filtered_pairs`, caps at `5` custom or `3` default series, and puts the user's active `primary_pair` first.
- **Code Anchor:** `dashboard/lakehouse/views.py:7-72`.
- **Likely Follow-Up:** *Why restrict `source_mode` strictly in `live_api` (`dashboard/lakehouse/views.py:441-443`)?* -> **Hint:** Unknown `source=` values silently normalize to `"auto"` instead of allowing unexpected code paths in `_resolve_latest_tick`.

### `Q056` · *Mid* — Why mark `DimPair` and `FactTrade` with `managed = False` and inherit from `ReadOnlyWarehouseAdmin`?

- **Spoken Answer:** `DimPair` and `FactTrade` map directly to dbt Gold tables `db_table = '"analytics"."dim_pair"'` and `'"analytics"."fact_trades"'` (`dashboard/lakehouse/models.py:14-15`, `dashboard/lakehouse/models.py:42-43`). Setting `managed = False` forbids Django's `makemigrations`/`migrate` from issuing `CREATE TABLE` or `ALTER TABLE` against dbt-owned analytics schemas. Meanwhile `ReadOnlyWarehouseAdmin` (`dashboard/lakehouse/admin.py:6-20`) returns `False` for `has_add_permission`, `has_change_permission`, and `has_delete_permission` so Django Admin serves safely as a searchable/filterable data browser without letting staff corrupt ELT tables `[From commits/docs: admin.py:7]`.
- **Code Anchor:** `dashboard/lakehouse/models.py:4-50`, `dashboard/lakehouse/admin.py:6-46`.
- **Likely Follow-Up:** *Look closely at `db_table = '"analytics"."fact_trades"'` — why the double quotes inside single quotes?* -> **Hint:** Instructs Django's PostgreSQL backend to treat `"analytics"."fact_trades"` as `<schema>.<table>` instead of searching for one literal identifier containing a dot!

### `Q057` · *Junior* — Why does `analytics.perf_days` only accept `(7, 30, 90)` in `analytics_view` whereas `/api/performance/` accepts `1..365`?

- **Spoken Answer:** `analytics_view` (`dashboard/lakehouse/views.py:221-223`) snaps `perf_days` strictly to the three UI segmented buttons `7D`, `30D`, and `90D` so one of the three pills is always visibly `.active` (`dashboard/lakehouse/templates/lakehouse/analytics.html:41-45`). Meanwhile `performance_api` (`dashboard/lakehouse/views.py:401`) clamps `1..365` cleanly so external API callers can request any integer window (`[Inferred]`).
- **Code Anchor:** `dashboard/lakehouse/views.py:221-223`, `dashboard/lakehouse/views.py:401`, `dashboard/lakehouse/templates/lakehouse/analytics.html:41-45`.
- **Likely Follow-Up:** *What does `analytics_view:217-220` do with `zoom=1Y` vs `zoom=ALL`?* -> **Hint:** Both map to `365` days in `zoom_map = {"1W": 7, "1M": 30, "1Y": 365, "ALL": 365}`.

### `Q058` · *Mid* — Explain how `Multi-Pair Normalized Performance` (`services.get_multi_pair_candle_performance`) compares $60,000 BTC with $0.15 ADA on one axis.

- **Spoken Answer:** Plotting raw prices puts BTC at `$60,000` and ADA flat along `$0`. Instead, `dashboard/lakehouse/services.py:177-189` takes the very first positive converted close (`base_close`) in the selected window (`7D`, `14D`, `30D`, `90D`) and computes cumulative percentage return `pct_change = ((price - base_close) / base_close) * 100.0` rounded to 2 decimals. Every line begins at `0%` on Day 0, so the y-axis cleanly compares relative outperformance (seen on both Overview hero chart and Analytics top-right chart).
- **Code Anchor:** `dashboard/lakehouse/services.py:164-193`.
- **Likely Follow-Up:** *Why still convert prices into `display_currency` before computing percentage change (`:179`)?* -> **Hint:** Using spot FX cancels out identically on a ratio, though converting first handles missing FX rates consistently (`converted if converted is not None else float(row["close"])`) and stores matching converted `close` values in each point!

### `Q059` · *Junior* — Why did `Pipeline & QA` show `0.0% OK` when `0 OK`, `12 Divergent`, and `3201 No Stream` rows existed (`04-pipeline-qa.png`)?

- **Spoken Answer:** `get_reconciliation_health` (`dashboard/lakehouse/services.py:131-142`) computes `streamed_total = counts["OK"] + counts["DIVERGENT"]` and `ok_pct = counts["OK"] / streamed_total * 100`. Notice it intentionally excludes `NO_STREAM_DATA` (`3,201` historical days before streaming started) from the percentage denominator so past history doesn't dilute live streaming QA! Since all 12 streamed-day rows had partial intraday capture (`DIVERGENT`), `0 / 12 = 0.0% OK` (`overall_ok_pct` is also returned separately in the dict at `:136`).
- **Code Anchor:** `dashboard/lakehouse/services.py:131-142`, `dashboard/lakehouse/templates/lakehouse/pipeline.html:29-37`.
- **Likely Follow-Up:** *Where does `/metrics/` use that exact calculation?* -> **Hint:** `dashboard/lakehouse/services.py:424` divides `recon["ok_pct"] / 100.0` to export `lakehouse_reconciliation_ok_ratio 0.0000`.

### `Q060` · *Mid* — How do Django's custom template filters in `templatetags/lakehouse_extras.py` avoid `ValueError` or unreadable numbers?

- **Spoken Answer:** All formatting filters guard `None` and `""` returning em-dash `"—"` (`dashboard/lakehouse/templatetags/lakehouse_extras.py:10`, `dashboard/lakehouse/templatetags/lakehouse_extras.py:22`, `dashboard/lakehouse/templatetags/lakehouse_extras.py:32`, `dashboard/lakehouse/templatetags/lakehouse_extras.py:40`, `dashboard/lakehouse/templatetags/lakehouse_extras.py:50`). `fmt_price` (`:20-26`) adapts decimal places automatically (`4` decimals for penny coins `< $10` like `$0.1491` `ADA-USD` or `$0.0592` `DOGE-USD`, and `2` decimals for `$59,671.63` `BTC-USD`), `fmt_vol` (`:38-44`) toggles `2` vs `4` decimals at `100`, `fmt_pct` (`:48-54`) prefixes `+` only when positive, and `_format_iso_datetime` (`:8-16`) catches `ValueError` returning safe fallback string slices if timestamps vary.
- **Code Anchor:** `dashboard/lakehouse/templatetags/lakehouse_extras.py:1-67`.
- **Likely Follow-Up:** *Compare `fmt_price` (`dashboard/lakehouse/templatetags/lakehouse_extras.py:25`) with JavaScript `formatMoney` (`dashboard/lakehouse/templates/lakehouse/live.html:102`) — do they stay consistent?* -> **Hint:** Yes! Both check `num > 0 && num < 10 ? 4 : 2` (`dashboard/lakehouse/templates/lakehouse/overview.html:204`, `dashboard/lakehouse/templates/lakehouse/live.html:102`) so initial SSR numbers match subsequent AJAX updates identically!

---

## Category 6: Frontend UI, Chart.js & AJAX Interactivity (`Q061`–`Q072`)

### `Q061` · *Junior* — How do the top global filters (`Base Asset`, `Quote`, `FX Display`) persist cleanly as you click between all 4 tabs?

- **Spoken Answer:** `views._base_context` constructs `query_suffix = f"?pair={pair}&quote={selected_quote}&currency={display_currency}"` (`dashboard/lakehouse/views.py:90`), and `dashboard/lakehouse/templates/lakehouse/base.html:287-296` appends `{{ query_suffix }}` to the logo brand link and every navigation tab URL (`/live/{{ query_suffix }}`, `/analytics/{{ query_suffix }}`, `/pipeline/{{ query_suffix }}`), as well as `View all →` (`dashboard/lakehouse/templates/lakehouse/overview.html:80`) and API links on `dashboard/lakehouse/templates/lakehouse/pipeline.html:84`!
- **Code Anchor:** `dashboard/lakehouse/views.py:90`, `dashboard/lakehouse/templates/lakehouse/base.html:287-338`.
- **Likely Follow-Up:** *Wait — what happens when you switch `Analytics & OHLC` zoom (`zoom=1W&hourly=1`) and then change `Base Asset` in `base.html`?* -> **Hint:** `<form method="get">` (`dashboard/lakehouse/templates/lakehouse/base.html:304`) submits only the three top `<select>` inputs (`pair`, `quote`, `currency`), resetting page-local query params like `zoom`/`hourly` cleanly.

### `Q062` · *Mid* — Explain how Overview renders all initial charts immediately on load without extra AJAX waterfall requests.

- **Spoken Answer:** Django serializes Python dicts safely into HTML `<script type="application/json">` islands using built-in `{{ compare_perf|json_script:"ov-compare-data" }}` (`dashboard/lakehouse/templates/lakehouse/overview.html:124`, `dashboard/lakehouse/templates/lakehouse/live.html:83`, `dashboard/lakehouse/templates/lakehouse/analytics.html:70-73`). Browser JavaScript parses them synchronously on DOM load (`JSON.parse(...)`) to paint `#ovHeroChart`, all 6 row `canvas.sparkline` canvases, `#liveStreamChart`, `#candleChart`, `#perfChart`, and `#ingestCompareChart` right away with zero loading spinners or XSS script-injection risks!
- **Code Anchor:** `dashboard/lakehouse/templates/lakehouse/overview.html:124-185`, `dashboard/lakehouse/templates/lakehouse/analytics.html:70-73`.
- **Likely Follow-Up:** *Why use Django's `json_script` filter instead of `{{ data|safe }}` directly inside `<script>`?* -> **Hint:** `|safe` is vulnerable to `</script>` XSS breaks if unescaped strings ever appear in payloads; `json_script` HTML-escapes angle brackets inside a dedicated non-executable JSON DOM tag.

### `Q063` · *Mid* — Why does Chart.js render our Candlestick chart using `type: "bar"` plus `wickPlugin` instead of installing `chartjs-chart-financial`?

- **Spoken Answer:** Chart.js 4 natively supports **floating bar arrays** `[open, close]` (`dashboard/lakehouse/templates/lakehouse/analytics.html:155`) colored sage (`close >= open`) or terracotta (`close < open`), but doesn't draw high-low wicks. Rather than importing extra third-party CDN financial plugins, `dashboard/lakehouse/templates/lakehouse/analytics.html:116-143` defines a lightweight 28-line custom Chart.js plugin (`wickPlugin` implementing `afterDatasetsDraw`) that clips to `chartArea`, walks `meta.data`, and draws crisp vertical lines from `y.getPixelForValue(pt.high)` to `y.getPixelForValue(pt.low)` `[Inferred]`.
- **Code Anchor:** `dashboard/lakehouse/templates/lakehouse/analytics.html:116-189`.
- **Likely Follow-Up:** *Look closely at `dashboard/lakehouse/templates/lakehouse/analytics.html:103-114` (`computeCandleBounds`): why add an `8%` padding around `[lo, hi]` with `beginAtZero: false`?* -> **Hint:** Starting BTC at `$0` would crush `$57k–$62k` daily candles into unreadable 2-pixel slivers; `beginAtZero: false` + 8% margin frames wicks cleanly inside the canvas (`dashboard/lakehouse/templates/lakehouse/analytics.html:179-181`).

### `Q064` · *Mid* — Explain what happens step-by-step in JS & Python when clicking `Hourly OHLC` on Analytics (`07-analytics-hourly-toggle.png`).

- **Spoken Answer:** Clicking `#hourlyToggleBtn` (`dashboard/lakehouse/templates/lakehouse/analytics.html:274-281`) flips `useHourly` to `true`, applies `.btn-dark` changing text to `Showing: Hourly OHLC`, calls `refreshCandlesCard()`, and fetches `/api/ohlc/?pair=...&currency=...`. Django (`dashboard/lakehouse/views.py:361-373`) calls `services.get_hourly_ohlc`, queries `analytics.agg_hourly_ohlc`, converts currencies, and returns JSON. Back in the browser, `applyCandleSeries()` recomputes y-bounds (`computeCandleBounds`), updates `#candleChart` and `#candleVolChart`, updates `#candleTitle` and `#volumeLabel`, and calls `syncUrlParams()` (`history.replaceState`) so `&hourly=1` appears in the URL without reloading the tab!
- **Code Anchor:** `dashboard/lakehouse/templates/lakehouse/analytics.html:213-281`, `dashboard/lakehouse/views.py:361-373`.
- **Likely Follow-Up:** *What happens next if you click `1W` after toggling `Hourly OHLC`?* -> **Hint:** The zoom listener (`dashboard/lakehouse/templates/lakehouse/analytics.html:261-272`) resets `useHourly = false`, strips `.btn-dark`, fetches `/api/candles/?days=7`, and sets `&hourly=0` in the URL.

### `Q065` · *Mid* — What race condition does `AbortController` prevent inside `overview.html` and `live.html`?

- **Spoken Answer:** Both `pollOverviewLive()` (`dashboard/lakehouse/templates/lakehouse/overview.html:193-215`) and `pollLive()` (`dashboard/lakehouse/templates/lakehouse/live.html:152-191`) run on repeating timers (`setInterval`) AND immediately on clicks (`Postgres Stream` / `Coinbase Spot` toggle or `Resume`). If one slow `/api/live/` Coinbase fetch takes 3.5 seconds while the user clicks `Coinbase Spot` or the 2-second timer ticks again, without `ovAbort.abort()` / `liveAbort.abort()`, an older stale response could arrive *after* the newer response and overwrite the chart/price backward! Catching `e.name !== "AbortError"` ignores intentional cancellations cleanly.
- **Code Anchor:** `dashboard/lakehouse/templates/lakehouse/overview.html:189-214`, `dashboard/lakehouse/templates/lakehouse/live.html:91`, `dashboard/lakehouse/templates/lakehouse/live.html:154-190`.
- **Likely Follow-Up:** *Why use `chart.update("none")` on `dashboard/lakehouse/templates/lakehouse/live.html:186` instead of `chart.update()`?* -> **Hint:** Passing `"none"` skips Chart.js re-animation frames every 2 seconds (`animation: false` at `:136`), avoiding CPU churn and jitter on real-time ticks.

### `Q066` · *Junior* — Notice `liveStreamChart` (`dashboard/lakehouse/templates/lakehouse/live.html:174-185`) handles `postgres_stream` differently from `coinbase_ticker` — explain how!

- **Spoken Answer:** When `/api/live/` reports `data.source === "postgres_stream"` with a non-empty `data.points` array, `dashboard/lakehouse/templates/lakehouse/live.html:175-177` replaces `chart.data.labels` and `data.datasets[0].data` completely with the latest 60 trades from PostgreSQL. Otherwise (when using `coinbase_ticker` fallback or `postgres_cached`), `:178-185` appends the newest single tick cleanly onto the existing chart and calls `.shift()` once `length > 60` (`02-live-stream.png` visually shows stored Postgres ticks transitioning smoothly into appended live Coinbase spot ticks!).
- **Code Anchor:** `dashboard/lakehouse/templates/lakehouse/live.html:174-187`.
- **Likely Follow-Up:** *Does `live.html`'s `Recent Streamed Trades` table also append new rows from `/api/live/`?* -> **Hint:** No (`dashboard/lakehouse/templates/lakehouse/live.html:64-75`) — `#recentTradesBody` renders on initial load from `analytics.fact_trades` and stays static until full page reload / `↻ Refresh`.

### `Q067` · *Junior* — Why didn't Chart.js throw errors when `sparkline` rendered 6 tiny graphs inside Market Overview?

- **Spoken Answer:** Each sparkline (`dashboard/lakehouse/templates/lakehouse/overview.html:66`) sets `width="90" height="26"` explicitly alongside `responsive: false`, `legend: { display: false }`, `tooltip: { enabled: false }`, and hidden `x`/`y` scales (`:179-183`), and exits early cleanly if `raw` points are empty (`if (!raw.length || !window.Chart) return;`).
- **Code Anchor:** `dashboard/lakehouse/templates/lakehouse/overview.html:66`, `dashboard/lakehouse/templates/lakehouse/overview.html:160-185`.
- **Likely Follow-Up:** *Why set `responsive: false` on sparklines (`:180`) while setting `responsive: true, maintainAspectRatio: false` on hero/OHLC charts?* -> **Hint:** Fixed `90×26px` table cells shouldn't trigger ResizeObserver reflows on every browser resize, whereas large flex/grid cards must stretch to fill card containers (`height: 310px` / `280px`).

### `Q068` · *Junior* — What happens visually if PostgreSQL is down or `dbt run` hasn't executed yet when someone visits `/`?

- **Spoken Answer:** `dashboard/lakehouse/templates/lakehouse/base.html:340-351` renders contextual banners without throwing HTTP 500: if `not status.db_connected`, it shows an alert banner telling the user to start PostgreSQL / check `.env` (including the DB exception message `{{ status.error }}`); if connected cleanly to Postgres yet `fact_trades` or `reconciliation` counts return `None`, it displays an info banner instructing the user to run `cd dbt && dbt run --profiles-dir .`.
- **Code Anchor:** `dashboard/lakehouse/templates/lakehouse/base.html:340-351`, `dashboard/lakehouse/repository.py:40-65`.
- **Likely Follow-Up:** *Wait — security check: is showing `{{ status.error }}` in `dashboard/lakehouse/templates/lakehouse/base.html:344` completely safe in public deployments?* -> **Hint:** Great Stage 9 critique! Displaying raw DB connection exception strings can leak host/port/user details in public environments if not gated behind `DEBUG`.

### `Q069` · *Mid* — How does `dashboard/lakehouse/templates/lakehouse/overview.html:193-215` know how to update `raw_trades` count live every 3 seconds without adding another API call?

- **Spoken Answer:** `/api/live/` (`services.get_live_stream_snapshot`, `dashboard/lakehouse/services.py:391`) includes `"raw_trades_total": _safe_count("public.raw_trades")` inside its JSON response alongside the live tick price, so `dashboard/lakehouse/templates/lakehouse/overview.html:209-211` piggybacks off the existing 3-second poll to update `#ovRawTrades` with `.toLocaleString()` formatting `[Inferred]`.
- **Code Anchor:** `dashboard/lakehouse/services.py:391`, `dashboard/lakehouse/templates/lakehouse/overview.html:209-211`.
- **Likely Follow-Up:** *Do `raw_candles` and `fact_trades` on Overview (`:92-98`) also update every 3 seconds?* -> **Hint:** No (`#ovRawTrades` has an `id`, while `raw_candles` and `fact_trades` are static SSR batch/dbt counts).

### `Q070` · *Mid* — Explain the CSS/UX design of `base.html` and why dark/light badges distinguish statuses cleanly without external Tailwind/Bootstrap CDNs.

- **Spoken Answer:** `dashboard/lakehouse/templates/lakehouse/base.html:10-281` defines semantic CSS custom properties (`--bg: #f4f3ec`, `--surface: #fcfcf8`, `--sage: #3f6a47`, `--terra: #b4653e`, `--stone: #858279`) plus `.table-wrap { overflow-x: auto }` and `@media (max-width: 960px)` responsive grid collapse (`:277-280`), avoiding external CSS framework CDNs completely (`[Inferred]`). Consistent green (`OK`, `badge-up`), terracotta (`DIVERGENT`, `badge-down`), and stone-grey (`NO_STREAM_DATA`) color tokens give instant visual QA scanning across all 4 tabs.
- **Code Anchor:** `dashboard/lakehouse/templates/lakehouse/base.html:10-281`.
- **Likely Follow-Up:** *Where do `.badge-OK`, `.badge-DIVERGENT`, and `.badge-NO_STREAM_DATA` come from?* -> **Hint:** Status strings from `dbt/models/marts/reconciliation.sql:27-31` interpolate dynamically into CSS class names `badge-{{ row.status }}` (`dashboard/lakehouse/templates/lakehouse/pipeline.html:68`, `dashboard/lakehouse/templates/lakehouse/overview.html:109`).

### `Q071` · *Junior* — Explain the `Pause` / `Resume` button behavior across Overview vs Live Stream.

- **Spoken Answer:** On Overview (`dashboard/lakehouse/templates/lakehouse/overview.html:226-231`), clicking `#ovPauseBtn` toggles `ovPaused`, switches button text to `▶ Resume`, adds `.paused` to `#globalLiveBadge`, and skips `/api/live/` inside `pollOverviewLive()` (the `3000ms` interval still checks `if (ovPaused) return;`). On Live Stream (`dashboard/lakehouse/templates/lakehouse/live.html:210-216`), `#livePauseBtn` actually calls `resetTimer()` which executes `clearInterval(pollTimer)` so zero timer ticks fire while paused, and changes polling speed cleanly via `#livePollSelect` (`2s`/`5s`/`10s`).
- **Code Anchor:** `dashboard/lakehouse/templates/lakehouse/overview.html:194`, `dashboard/lakehouse/templates/lakehouse/overview.html:226-233`, `dashboard/lakehouse/templates/lakehouse/live.html:193-199`, `dashboard/lakehouse/templates/lakehouse/live.html:210-218`.
- **Likely Follow-Up:** *Why does `Analytics & OHLC` not show any `LIVE` polling interval?* -> **Hint:** Analytics displays historical candles (`stg_candles`), hourly dbt OHLC (`agg_hourly_ohlc`), and daily reconciliation bars — batch/dbt datasets that only refresh on zoom/toggle clicks or `↻ Refresh`.

### `Q072` · *Mid* — What URL routes exist in `urls.py` beyond what the 4 HTML tabs visually click?

- **Spoken Answer:** Beyond `/`, `/live/`, `/analytics/`, `/pipeline/`, `/admin/`, `/metrics/`, and the 4 AJAX-consumed APIs (`/api/live/`, `/api/ohlc/`, `/api/candles/`, `/api/performance/`), `dashboard/lakehouse/urls.py:12-21` exposes programmatic JSON APIs: `/api/health/`, `/api/pairs/`, `/api/currencies/`, `/api/overview/`, `/api/reconciliation/`, and `/api/daily-volume/`, surfaced cleanly in the `JSON API & Admin Access` directory on `Pipeline & QA` (`dashboard/lakehouse/templates/lakehouse/pipeline.html:78-89`).
- **Code Anchor:** `dashboard/lakehouse/urls.py:7-23`, `dashboard/lakehouse/views.py:290-307`, `dashboard/lakehouse/templates/lakehouse/pipeline.html:78-89`.
- **Likely Follow-Up:** *Which endpoint returns non-200 HTTP status on backend failure?* -> **Hint:** `/api/health/` returns HTTP `503` when Postgres is unreachable (`dashboard/lakehouse/views.py:316`).

---

## Category 7: Infrastructure, Docker, Deployment & Observability (`Q073`–`Q084`)

### `Q073` · *Mid* — Explain Docker Compose `--profile` usage: how does the project handle machines with vs without local PostgreSQL on port `5432`?

- **Spoken Answer:** In `docker-compose.yml`, the `warehouse` Postgres 16 container sits under `profiles: ["docker-postgres"]` (`:21`), and the `dashboard` Gunicorn container sits under `profiles: ["web"]` (`:91`). On a clean laptop with no local database, running `docker compose --profile docker-postgres --profile web up -d` starts all 5 services (`README.md:86`). On a machine already running host PostgreSQL on port `5432` (`postgresql-x64-18`), omitting `docker-postgres` (`docker compose --profile web up -d`) avoids port conflicts and lets `airflow` and `dashboard` talk to host `:5432` via `host.docker.internal` (`:61,68,93,97`) `[From commits/docs: README.md:85-89]`.
- **Code Anchor:** `docker-compose.yml:18-23`, `docker-compose.yml:61-97`, `README.md:85-89`.
- **Likely Follow-Up:** *Wait — what is `extra_hosts: ["host.docker.internal:host-gateway"]` needed for?* -> **Hint:** Docker Desktop on Windows/macOS resolves `host.docker.internal` automatically, whereas Linux Docker engines require explicit `host-gateway` mapping (`:61,93`).

### `Q074` · *Mid* — Walk through `dashboard/Dockerfile` line by line: what happens at build time vs container startup?

- **Spoken Answer:** Using `python:3.12-slim` (`dashboard/Dockerfile:1`), we disable `.pyc` bytecode clutter and unbuffer stdout logs (`ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1`, `:5-6`), copy and install `requirements.txt` (`:8-9`) *before* `COPY dashboard` (`:11`) to maximize Docker layer caching! At build time, line `:14` runs `python manage.py collectstatic --noinput` baking static assets (`logo.jpg` + Django Admin CSS/JS) cleanly for WhiteNoise. At runtime (`CMD`, `:18`), it runs `python manage.py migrate --noinput` (creating/migrating Django auth/session tables) and boots `gunicorn config.wsgi:application --bind 0.0.0.0:8000 --workers 3 --timeout 60`.
- **Code Anchor:** `dashboard/Dockerfile:1-18`.
- **Likely Follow-Up:** *Why copy `requirements.txt` separately (`:8-9`) before `COPY dashboard` (`:11`)?* -> **Hint:** Editing Python templates/views won't invalidate the slow `pip install` Docker build cache layer!

### `Q075` · *Mid* — Explain WhiteNoise (`CompressedStaticFilesStorage`) in `dashboard/config/settings.py`.

- **Spoken Answer:** Normally Django's dev server serves static files only when `DEBUG=True`; under Gunicorn (`DJANGO_DEBUG=false` in `docker-compose.yml:104`), Django refuses to serve `/static/`. Putting `"whitenoise.middleware.WhiteNoiseMiddleware"` right below `SecurityMiddleware` (`dashboard/config/settings.py:35-36`) and setting `CompressedStaticFilesStorage` (`:100`) lets Python/Gunicorn serve compressed static assets directly with cache headers — saving us from deploying and configuring a separate Nginx container (`README.md:151`).
- **Code Anchor:** `dashboard/config/settings.py:34-43`, `dashboard/config/settings.py:96-101`.
- **Likely Follow-Up:** *Why use `CompressedStaticFilesStorage` instead of `CompressedManifestStaticFilesStorage`?* -> **Hint:** Avoids build/runtime `ValueError` crashes on missing hashed filenames if Django tests/dev runs haven't executed `collectstatic` yet (`[Inferred]`).

### `Q076` · *Senior* — Explain the production TLS/HTTPS settings block at `dashboard/config/settings.py:103-108`.

- **Spoken Answer:** Whenever `DEBUG` is `False` (as in Docker `--profile web`), Django activates reverse-proxy HTTPS trust via `SECURE_PROXY_SSL_HEADER = ("HTTP_X_FORWARDED_PROTO", "https")` (`:104`), marks `SESSION_COOKIE_SECURE` and `CSRF_COOKIE_SECURE` (`:105-106`, overridable via `DJANGO_COOKIE_SECURE=false` for local HTTP testing `[Inferred]`), optionally enables HTTP->HTTPS redirects (`DJANGO_SSL_REDIRECT`), and configures `SECURE_HSTS_SECONDS` (defaulting to 1 year `31536000`).
- **Code Anchor:** `dashboard/config/settings.py:16`, `dashboard/config/settings.py:103-108`, `docker-compose.yml:104`.
- **Likely Follow-Up:** *If `DJANGO_DEBUG=false` on `http://localhost:8000` (plain HTTP, no TLS proxy), what breaks unless `DJANGO_COOKIE_SECURE=false`?* -> **Hint:** Browsers ignore `Secure` session/CSRF cookies over HTTP, preventing `/admin/` sign-in form submissions (`CSRF verification failed` / infinite login redirect).

### `Q077` · *Mid* — How does Prometheus observability (`/metrics/`) work, and what alerts would you wire in Grafana/Prometheus?

- **Spoken Answer:** `GET /metrics/` (`dashboard/lakehouse/views.py:454-459` -> `dashboard/lakehouse/services.py:398-432`) returns Prometheus `0.0.4` text format containing 6 live gauges: `lakehouse_db_up` (`1`/`0`), row counts (`raw_trades`, `raw_candles`, `fact_trades`), `lakehouse_reconciliation_ok_ratio`, and `lakehouse_reconciliation_total{status=...}` (`OK`, `DIVERGENT`, `NO_STREAM_DATA`). In production (`README.md:156`), I would wire Prometheus + Alertmanager alerts on: `lakehouse_db_up == 0`, `rate(lakehouse_raw_trades_total[5m]) == 0` (ingestion stalled), and `lakehouse_reconciliation_ok_ratio < 0.9` `[Inferred]`.
- **Code Anchor:** `dashboard/lakehouse/views.py:454-459`, `dashboard/lakehouse/services.py:398-432`, `README.md:156`.
- **Likely Follow-Up:** *Notice `/metrics/` computes live `SELECT COUNT(*)` queries on every Prometheus scrape — how would that behave at 500M rows?* -> **Hint:** Full-table exact `COUNT(*)` sequentially scans PostgreSQL MVCC tuples; at scale we'd swap to `pg_stat_user_tables.n_live_tup` estimates or async cached counters!

### `Q078` · *Junior* — Walk through every step in `.github/workflows/ci.yml`.

- **Spoken Answer:** Triggered automatically on `push` and `pull_request` to `main` (`.github/workflows/ci.yml:3-7`), job `lint-and-test` runs on `ubuntu-latest` with Python `3.12`: (1) installs `requirements.txt` (`:18`), (2) runs `ruff check ingestion airflow dashboard` (`:20`), (3) runs `python -m unittest discover -s ingestion -p "tests.py"` executing 6 mocked unit tests (`:22`), and (4) sets `DJANGO_DB_ENGINE=sqlite` to run `python dashboard/manage.py test lakehouse` executing 10 unit/API/template view tests (`:23-26`).
- **Code Anchor:** `.github/workflows/ci.yml:1-26`, `ingestion/tests.py:1-100`, `dashboard/lakehouse/tests.py:1-120`.
- **Likely Follow-Up:** *Why did commit `f087e26` have to `chmod +x dashboard/manage.py` for CI?* -> **Hint:** Ruff's `EXE001` rule flags Python files carrying a `#!/usr/bin/env python` shebang (`dashboard/manage.py:1`) if the git executable file mode isn't set (`commit f087e26`) `[From commits/docs]`.

### `Q079` · *Mid* — Why don't CI tests boot Kafka or PostgreSQL service containers today?

- **Spoken Answer:** Keeping CI strictly mocked + SQLite (`DJANGO_DB_ENGINE=sqlite`) delivers fast sub-minute PR checks cleanly with zero flaky external Coinbase network calls (`[Inferred]`). As a trade-off, CI validates Python logic (`SequenceTracker`, `parse_trade_record`, `build_failure_payload`, currency USD pivot, query bounds, views, HTTP status codes), while PostgreSQL-specific SQL (`array_agg(...)[1]`, `DISTINCT ON`, `ROW_NUMBER()`) and `dbt test` are verified against live Postgres rather than GitHub Actions.
- **Code Anchor:** `.github/workflows/ci.yml:21-26`, `dashboard/config/settings.py:65-71`.
- **Likely Follow-Up:** *How could we add Postgres + dbt SQL coverage to CI cleanly next?* -> **Hint:** Add a `services: postgres` job in `.github/workflows/ci.yml` that seeds sample `raw_trades` / `raw_candles` rows and executes `dbt run && dbt test` + repository SQL smoke tests!

### `Q080` · *Junior* — What happens if you forget `.venv` activation or `.env` copy when first running this repo (`docs/USER_GUIDE.md:51`)?

- **Spoken Answer:** Skipping `.venv` activation triggers `ModuleNotFoundError: No module named 'websocket'` (or `django`, `kafka`) because global system Python doesn't have `requirements.txt` installed (`docs/USER_GUIDE.md:51`). Forgetting `cp .env.example .env` doesn't crash immediately because every module provides hardcoded localhost/default fallbacks (`ingestion/db.py:13-17`, `dashboard/config/settings.py:12-20`), except custom settings like `ALERT_WEBHOOK_URL` or production `DJANGO_SECRET_KEY` won't load!
- **Code Anchor:** `docs/USER_GUIDE.md:51`, `.env.example:1-15`, `ingestion/db.py:13-17`.
- **Likely Follow-Up:** *Where would running without `.env` actually bite security if deployed?* -> **Hint:** Default fallback `"dev-only-crypto-lakehouse-secret-key"` (`dashboard/config/settings.py:13`) and `"change-me-in-production"` (`docker-compose.yml:103`) are public in git!

### `Q081` · *Mid* — Why pin versions using `>=...,<...` ranges in `requirements.txt` instead of blank names (`CORRECTIONS.md:11-34`)?

- **Spoken Answer:** Early project review (`CORRECTIONS.md:5`, `CORRECTIONS.md:11-34`) flagged unpinned dependencies as the #1 root cause of day-one breakage (for instance old `kafka-python < 2.2` breaking on Kafka `3.8+`/`4.0`, and SQLAlchemy 2.0 breaking 1.4 parameter syntax in the older Streamlit draft). Pinning lower/upper compatible bounds (`kafka-python>=2.2.0`, `django>=5.1,<6.1`, `psycopg2-binary>=2.9,<3`, `whitenoise>=6.7,<7`, `gunicorn>=22,<24`, `requirements.txt:1-10`) keeps builds reproducible across host `.venv`, Docker images, and GitHub Actions!
- **Code Anchor:** `requirements.txt:1-10`, `CORRECTIONS.md:11-34`.
- **Likely Follow-Up:** *How do you lock exact patch versions identically for production deploys?* -> **Hint:** Generate a compiled lockfile via `pip freeze > requirements.lock` (`CORRECTIONS.md:31`).

### `Q082` · *Junior* — Why are `warehouse_data` and `airflow_db_data` declared under top-level `volumes:` in `docker-compose.yml`?

- **Spoken Answer:** Without named volumes (`docker-compose.yml:107-109`), running `docker compose down` destroys container writable layers along with all Airflow run history (`airflow-db`) and containerized Postgres tables (`warehouse`). Binding `/var/lib/postgresql/data` to named volumes preserves database files safely across container rebuilds and upgrades!
- **Code Anchor:** `docker-compose.yml:28-29`, `docker-compose.yml:43-44`, `docker-compose.yml:107-109`.
- **Likely Follow-Up:** *Does Kafka currently declare a named volume in `docker-compose.yml`?* -> **Hint:** Look at lines `:2-16` — `kafka` has no persistent volume declared yet, meaning `docker compose down` wipes queued Kafka topic files unless a volume is added! (Great operational observation!)

### `Q083` · *Mid* — Why run Django with `--workers 3 --timeout 60` in Gunicorn (`dashboard/Dockerfile:18`)?

- **Spoken Answer:** Standard synchronous Django views block a worker process during PostgreSQL SQL queries and 3-second Coinbase REST ticker/FX HTTP calls. Running `--workers 3` lets Gunicorn handle 3 concurrent HTTP requests simultaneously (e.g., `/api/live/` polling, `/analytics/` heavy candles query, and `/metrics/` Prometheus scrape at the same time), while `--timeout 60` (`dashboard/Dockerfile:18`) kills and respawns any hung worker within 60 seconds `[Inferred]`.
- **Code Anchor:** `dashboard/Dockerfile:18`, `dashboard/lakehouse/market_feed.py:17`, `dashboard/lakehouse/currency.py:129`.
- **Likely Follow-Up:** *Why keep HTTP timeouts (`timeout=3` in `dashboard/lakehouse/market_feed.py:17` and `dashboard/lakehouse/currency.py:129`) much lower than Gunicorn's `60s`?* -> **Hint:** Ensures slow external Coinbase calls fail fast in 3s and return graceful fallback data well before Gunicorn kills the entire worker process!

### `Q084` · *Junior* — Where do `.gitignore` and `ruff` cache exclusions prevent clutter or accidental credential leaks?

- **Spoken Answer:** `.gitignore` excludes `.env`, `.venv/`, `.ruff_cache/`, `staticfiles/`, `dbt/target/`, and `dbt/logs/` (`interview-guide/stage-00-recon-and-plan.md:15`, `commit 0dd9b0d`) so database passwords, compiled Python caches, multi-megabyte dbt SQL logs, and Docker static dumps never enter Git commits.
- **Code Anchor:** `interview-guide/stage-00-recon-and-plan.md:15`, `commit 0dd9b0d`.
- **Likely Follow-Up:** *Wait — `.env.example` IS committed: why is that okay?* -> **Hint:** Contains only dummy local defaults (`lake` / `lakepass` / `change-me-in-production`) and empty `ALERT_WEBHOOK_URL=`, serving as documentation without real secrets.

---

## Category 8: Debugging & Incident Response (`Q085`–`Q096`)

### `Q085` · *Scenario* — Suppose `docker compose ps` shows `kafka` crashed/restarted while `producer.py` was running. Walk through what happens and how you recover.

- **Spoken Answer:** While Kafka is unreachable, `producer.send()` buffers briefly and retries up to `PRODUCER_RETRIES=5` (`ingestion/producer.py:64`) before raising/logging delivery errors; Coinbase WebSocket matches arriving during the outage window aren't buffered across broker restarts (`SequenceTracker` logs gaps once streaming stabilizes). Meanwhile `consumer.py` stalls safely without losing committed offsets. Once `docker compose up -d kafka` comes healthy, restarting `producer.py` / `consumer.py` restores flow, and next `@daily` `daily_candles` still fills official OHLCV candles cleanly (`reconciliation.sql` highlights the exact gap day as `DIVERGENT`!).
- **Code Anchor:** `ingestion/producer.py:61-65`, `ingestion/consumer.py:60-68`, `dbt/models/marts/reconciliation.sql:26-31`.
- **Likely Follow-Up:** *Wait — does `producer.py` crash or keep WebSocket running if `producer.send()` raises?* -> **Hint:** Look at `ingestion/producer.py:131-134`: `on_message` only catches `(json.JSONDecodeError, KeyError, TypeError)`! An uncaught `KafkaTimeoutError` can raise inside `websocket-client`'s `on_error` / loop — an honest edge case worth hardening (`try ... except KafkaError`)!

### `Q086` · *Scenario* — PostgreSQL stops (`postgresql-x64-18` down). What fails, what stays up, and what does the user see?

- **Spoken Answer:** (1) `consumer.py` fails its next SQL `INSERT` / `commit` and stops (meanwhile Kafka keeps buffering new WebSocket trades safely from `producer.py`!). (2) `/api/health/` (`dashboard/lakehouse/views.py:316`) flips immediately from `200` to **HTTP `503`** cleanly for load balancers, and `/metrics/` (`dashboard/lakehouse/services.py:406`) emits `lakehouse_db_up 0`. (3) Human visitors loading `/` or other tabs still get **HTTP `200`** with the banner *"Warehouse Postgres is not reachable"* (`dashboard/lakehouse/templates/lakehouse/base.html:340-345`) without crashing Django tracebacks!
- **Code Anchor:** `dashboard/lakehouse/views.py:131-148`, `dashboard/lakehouse/views.py:313-316`, `dashboard/lakehouse/services.py:400-406`, `dashboard/lakehouse/templates/lakehouse/base.html:340-345`.
- **Likely Follow-Up:** *Notice `/api/live/?source=coinbase` vs `Overview`: once Postgres comes back up, does anything manual need running?* -> **Hint:** Restart `consumer.py` (`python ingestion/consumer.py`) to flush Kafka's backlog into `public.raw_trades`, and `/metrics/` flips right back to `lakehouse_db_up 1`.

### `Q087` · *Scenario* — Users report the Live Stream tab (`#livePriceValue`) keeps ticking normally, yet `Recent Streamed Trades` shows prices from 6 hours ago. Why?

- **Spoken Answer:** This exact split traces straight to Arrows `N`/`P` vs `O`! `#livePriceValue` and `#liveStreamChart` poll `/api/live/` (`dashboard/lakehouse/views.py:437-451`), reading live Coinbase Spot (`>120s` fallback) or Bronze `public.raw_trades`. By contrast, `Recent Streamed Trades` (`dashboard/lakehouse/templates/lakehouse/live.html:64-75`, `dashboard/lakehouse/views.py:182-184`) queries **dbt Gold `analytics.fact_trades`**, which only updates when `dbt_transform` runs (once `@daily` after `daily_candles` or manually via `dbt run --profiles-dir .`)! Plus `#recentTradesBody` isn't rewritten by `pollLive()` JS — a full `↻ Refresh` after `dbt run` shows the latest rows.
- **Code Anchor:** `dashboard/lakehouse/views.py:179-184`, `dashboard/lakehouse/services.py:196-216`, `dashboard/lakehouse/templates/lakehouse/live.html:64-75`.
- **Likely Follow-Up:** *How would you verify in 5 seconds whether `consumer.py` is actually inserting rows or just `dbt run` is stale?* -> **Hint:** Compare `raw_trades` vs `fact_trades` on `/pipeline/` (`04-pipeline-qa.png`: `76,433` vs `5,990`) or hit `/api/health/`!

### `Q088` · *Scenario* — Coinbase changes or hiccups and sends malformed JSON or a heartbeat message without `"price"` over WebSocket. How do `producer.py` and `consumer.py` react?

- **Spoken Answer:** Non-`"match"` control frames (`"heartbeat"`, `"subscriptions"`) return `False` cleanly at `ingestion/producer.py:88-89`. If a `"match"` frame lacks `"price"` or `"size"` or invalid JSON arrives, `on_message` catches `(json.JSONDecodeError, KeyError, TypeError)` (`:133-134`), logs a warning, and keeps the socket alive. Downstream, even if corrupted JSON landed in Kafka, `ingestion/consumer.py:85-87` catches `(KeyError, TypeError, ValueError)` from `parse_trade_record()` and skips only that bad record cleanly.
- **Code Anchor:** `ingestion/producer.py:87-109`, `ingestion/producer.py:131-134`, `ingestion/consumer.py:47-57`, `ingestion/consumer.py:83-87`.
- **Likely Follow-Up:** *What if Coinbase sends `price="0"` or negative quantity in valid float format?* -> **Hint:** `consumer.py` inserts it into Bronze `raw_trades` faithfully, then `dbt/models/staging/stg_trades.sql:22-23` and `dashboard/lakehouse/repository.py:268-269` filter `price > 0 AND size > 0` before charts or Gold marts ever use it!

### `Q089` · *Scenario* — Coinbase `/v2/exchange-rates?currency=USD` starts returning HTTP `503` while the user selects `FX Display: INR`. What happens?

- **Spoken Answer:** Look at `dashboard/lakehouse/currency.py:126-144`: `get_fx_rates()` catches `requests.RequestException` after 3s and returns the cached `_FX_CACHE["rates"]` (if warmed earlier within process lifetime, stale rates continue working cleanly!). On a cold start with empty cache (`_FX_CACHE["rates"] == {"USD": 1.0}`, `live = False`), `resolve_effective_currency("USD", "INR", {"USD": 1.0})` (`dashboard/lakehouse/currency.py:82-94`) sees `"INR" not in fx_rates`, switches `effective_currency` back to `"USD"`, and displays honest `$` pricing (`currency_symbol("USD")`) instead of crashing HTTP 500 or mislabeling `$` numbers as `₹`!
- **Code Anchor:** `dashboard/lakehouse/currency.py:82-94`, `dashboard/lakehouse/currency.py:115-144`.
- **Likely Follow-Up:** *Does `_FX_CACHE` expire stale cached rates after 300s if Coinbase stays down for 2 hours?* -> **Hint:** `now - timestamp < 300` misses cache to retry Coinbase every 300s, and on failure the `except` block returns the last known valid dictionary cleanly rather than wiping it (`:142-144`).

### `Q090` · *Scenario* — A teammate opens `/analytics/`, sees `Daily candles` load fine, clicks `Hourly OHLC`, and gets an empty chart. How do you debug it?

- **Spoken Answer:** First inspect Browser DevTools Network tab checking `GET /api/ohlc/?pair=...` HTTP `200` and its `"ohlc"` JSON array (`dashboard/lakehouse/templates/lakehouse/analytics.html:244-251`). If `"ohlc": []` (empty), open `Pipeline & QA` (`/pipeline/`) and compare `raw_trades` vs `fact_trades`: either `producer.py`/`consumer.py` never ran for that pair (`raw_trades` has 0 trades for e.g. `ETH-EUR`), OR `raw_trades` has rows yet `dbt_transform` hasn't run to rebuild `analytics.agg_hourly_ohlc`! Fix by streaming a few trades for that pair and running `cd dbt && dbt run --profiles-dir .`.
- **Code Anchor:** `dashboard/lakehouse/templates/lakehouse/analytics.html:243-259`, `dashboard/lakehouse/views.py:361-373`, `dbt/models/marts/agg_hourly_ohlc.sql:11-21`.
- **Likely Follow-Up:** *Wait — what if `ohlc_api` worked yet switching back to `Daily` fails?* -> **Hint:** Compare `repository.get_candle_rows` (`analytics.stg_candles`) vs `get_hourly_ohlc_rows` (`analytics.agg_hourly_ohlc`).

### `Q091` · *Scenario* — An Airflow `daily_candles` task fails at 00:05 UTC, and someone notices an external Slack/Discord webhook secret never fired—OR worries whether logs leaked the secret. Check `alerting.py`.

- **Spoken Answer:** Check two places: (1) inside container `airflow`, verify `ALERT_WEBHOOK_URL` isn't empty (`docker-compose.yml:74` defaults to `${ALERT_WEBHOOK_URL:-}`) — empty strings exit early cleanly at `airflow/dags/alerting.py:27-28`; (2) inspect Airflow task logs (`http://localhost:8080`): if delivery failed (`HTTP 401`/`404` or DNS timeout), `airflow/dags/alerting.py:34-35` guarantees ONLY `"Failed to deliver alert webhook (HTTPError)."` prints — never logging the secret URL!
- **Code Anchor:** `airflow/dags/alerting.py:24-35`, `docker-compose.yml:74`.
- **Likely Follow-Up:** *Could `build_failure_payload` (`:16-21`) ever truncate/fail if `context.get("exception")` contains non-string exception objects?* -> **Hint:** Python f-string `error={exc}` calls `str(exc)`, and `requests.post(json=payload)` handles standard JSON UTF-8 cleanly.

### `Q092` · *Scenario* — Someone connects Django locally on Windows and hits `"OperationalError: connection refused (localhost:5432)"`, while Docker `airflow` works fine (or vice versa). Why?

- **Spoken Answer:** Port `5432` wiring depends on which Postgres mode is active! If host Postgres (`postgresql-x64-18`) is stopped and the user ran `docker compose up -d` *without* `--profile docker-postgres` (`docker-compose.yml:21`), NOTHING is listening on `localhost:5432`! Conversely, if BOTH host Postgres AND `--profile docker-postgres` ran on Windows/macOS, port `5432` binding collides or shadows host Postgres (`README.md:85-89`). Also remember inside Docker, containers must use `host.docker.internal` (host `.env` keeps `PG_HOST=localhost`).
- **Code Anchor:** `docker-compose.yml:18-23`, `docker-compose.yml:68`, `docker-compose.yml:97`, `README.md:85-89`.
- **Likely Follow-Up:** *How do you verify quickly in Windows/Python whether Django is reaching Postgres?* -> **Hint:** Hit `/api/health/` (`health_api`), check `docker compose --profile web ps`, or run `dbt debug --profiles-dir .` inside `dbt/`.

### `Q093` · *Scenario* — You deploy `dashboard` via `docker compose --profile web up -d`, open `http://127.0.0.1:8000/admin/`, and `/admin/` styling or `logo.jpg` is broken (`404`). What went wrong?

- **Spoken Answer:** Because `docker-compose.yml:104` runs the `dashboard` image with `DJANGO_DEBUG=false`, Django no longer serves uncollected static folders. Either `collectstatic --noinput` (`dashboard/Dockerfile:14`) failed/was skipped in a custom build, OR someone mounted a stale volume over `/app/dashboard` hiding the baked `STATIC_ROOT` (`staticfiles/`). Running `docker compose --profile web build --no-cache dashboard` regenerates `staticfiles/` via WhiteNoise `CompressedStaticFilesStorage`.
- **Code Anchor:** `dashboard/Dockerfile:11-15`, `dashboard/config/settings.py:36`, `dashboard/config/settings.py:96-101`, `docker-compose.yml:104`.
- **Likely Follow-Up:** *What other symptom shows up under `DJANGO_DEBUG=false` over plain HTTP?* -> **Hint:** Remember `SESSION_COOKIE_SECURE` / `CSRF_COOKIE_SECURE` (`dashboard/config/settings.py:105-106`) unless `DJANGO_COOKIE_SECURE=false` is passed!

### `Q094` · *Scenario* — On Analytics (`analytics.html`), you click `BTC-USD` and wicks look weird — opens/closes look inverted from high/low or clipped at top. Where do you check first?

- **Spoken Answer:** Check two exact places: (1) Coinbase REST column unpacking order in `airflow/dags/daily_candles_dag.py:66` (`ts, low, high, open_, close, volume` — if ever reordered, `low` and `open` swap, violating `low <= min(open, close)`!); and (2) `dashboard/lakehouse/templates/lakehouse/analytics.html:103-143` (`computeCandleBounds` calculating `min`/`max` across `low`/`high` + 8% padding, and `wickPlugin` drawing vertical lines `y.getPixelForValue(pt.high)` to `pt.low`).
- **Code Anchor:** `airflow/dags/daily_candles_dag.py:59-67`, `dashboard/lakehouse/templates/lakehouse/analytics.html:103-143`.
- **Likely Follow-Up:** *Why call `ctx.save()` / `ctx.rect(chartArea...)` / `ctx.clip()` / `ctx.restore()` inside `wickPlugin` (`:122-141`)?* -> **Hint:** Prevents zoomed or padded candlestick wicks from bleeding over the chart's X/Y axis labels!

### `Q095` · *Scenario* — Why did an earlier `ruff check` fail in GitHub Actions CI before commits `f087e26` and `4a966ee`, and how did you fix CI?

- **Spoken Answer:** Two distinct CI issues surfaced in commit history `[From commits/docs]`: first, `dashboard/manage.py:1` starts with `#!/usr/bin/env python`, causing Ruff `EXE001` (`shebang present without executable permission`) until commit `f087e26` set file executable bit `+x` in Git; second, Ruff's `isort` rule sorted `import alerting` cleanly only after `pyproject.toml:1-3` declared `known-third-party = ["airflow"]` and `known-first-party = ["alerting"]` in commit `4a966ee`.
- **Code Anchor:** `.github/workflows/ci.yml:20`, `pyproject.toml:1-3`, `dashboard/manage.py:1`.
- **Likely Follow-Up:** *How do you verify Ruff passes cleanly before pushing next time?* -> **Hint:** Run `ruff check ingestion airflow dashboard` locally inside `.venv` (`README.md:152`, `.github/workflows/ci.yml:20`).

### `Q096` · *Scenario* — You run `dbt test --profiles-dir .` and `unique_stg_trades_trade_id` fails (Wait: can that happen even with `ROW_NUMBER()`?). What would cause `dbt test` to fail cleanly?

- **Spoken Answer:** For `stg_trades`, `ROW_NUMBER() OVER (PARTITION BY trade_id ...)` mathematically guarantees uniqueness on `trade_id`, so `unique_stg_trades_trade_id` shouldn't fail unless SQL was modified — instead, the realistic real-world `dbt test` failure triggers are: (1) `not_null` failing if an unexpected null `product_id`/`price` bypassed upstream checks (note `dbt/models/staging/stg_trades.sql:22-23` handles `price`/`size` nulls since SQL `NULL > 0` is false, yet `product_id` could be `NULL`!), or (2) **`accepted_values`** failing on `dim_pair.quote_currency` (`dbt/models/schema.yml:44-46`) if someone adds `CRYPTO_PAIRS=SOL-JPY` or `ADA-AUD` without adding `"JPY"`/`"AUD"` to `schema.yml`!
- **Code Anchor:** `dbt/models/schema.yml:4-46`, `dbt/models/staging/stg_trades.sql:21-23`.
- **Likely Follow-Up:** *If `dbt_test` fails inside `dbt_transform`, does it corrupt existing Gold tables (`Box 11`)?* -> **Hint:** `dbt run` (`airflow/dags/dbt_run_dag.py:23`) already materialized tables before `dbt_test` (`:27`) ran — a classic nuance where "staging view + swap/blue-green table" or running write-audit-publish prevents exposing failing marts!

---

## Category 9: Honest Weaknesses, Trade-Offs & Role-Specific Probes (`Q097`–`Q108`)

*(Detailed analysis of every weakness below appears in **Stage 9**; these answers coach you to sound candid, grounded, and senior.)*

### `Q097` · *Honest Critique* — What are the top 3 production gaps in this codebase today if we tried to put it on the public internet?

- **Spoken Answer:** First, all 10 JSON API endpoints and `/metrics/` (`dashboard/lakehouse/urls.py:12-22`) are **unauthenticated and un-rate-limited** — public traffic could hammer PostgreSQL (`SELECT COUNT(*)` on `/api/health/` or `/metrics/`). Second, our single-broker Kafka (`docker-compose.yml:15`) lacks persistent volumes and `consumer.py` relies on auto-commit + row-by-row inserts. Third, CI only runs mocked + SQLite tests (`.github/workflows/ci.yml:25`) with zero real Postgres/dbt execution or browser E2E checks in GitHub Actions.
- **Code Anchor:** `dashboard/lakehouse/urls.py:12-22`, `docker-compose.yml:2-16`, `.github/workflows/ci.yml:20-26`.
- **Likely Follow-Up:** *Which of those 3 would you fix on Day 1 for an internal company deployment?* -> **Hint:** Add Nginx/API token auth + rate limiting in front of `/api/*` and `/metrics/`, plus Kafka volume + `postgres` CI service container.

### `Q098` · *Honest Critique* — Look closely at `dbt/models/marts/agg_daily_volume.sql:7` and `dbt/models/marts/fact_trades.sql:18`: why are columns named `total_value_usd` and `trade_value_usd` when you track `BTC-EUR` and `BTC-GBP`?

- **Spoken Answer:** Honestly, that's legacy column naming carried over from early USD-only pairs (`a3e48b5` added EUR/GBP support afterward). In SQL (`dbt/models/marts/fact_trades.sql:17-18`), both `notional_value` and `trade_value_usd` compute `t.size * t.price` verbatim in the pair's quote currency (meaning Euros for `BTC-EUR`), rather than joining daily FX rates in SQL! To keep dashboard numbers accurate without breaking SQL tests yet, `dashboard/lakehouse/services.py:107-113` converts `total_value_usd` by using `pair_quote_currency(pair)` (`EUR`) as `from_curr` (`USD`-pivot math) rather than assuming USD blindly.
- **Code Anchor:** `dbt/models/marts/fact_trades.sql:17-18`, `dbt/models/marts/agg_daily_volume.sql:6-7`, `dashboard/lakehouse/services.py:107-113`.
- **Likely Follow-Up:** *How should you fix that properly in a future dbt refactor?* -> **Hint:** Rename/deprecate `trade_value_usd` unless multiplied by a daily FX rate seed/table (`stg_fx_rates`), leaving `notional_value` strictly in native quote currency `[Inferred]`.

### `Q099` · *Honest Critique* — Is converting 350 days of historical OHLC candles using *today's* Coinbase Spot FX rate (`dashboard/lakehouse/currency.py:128`) financially accurate?

- **Spoken Answer:** No — it's an explicit display approximation (`[Inferred]`). `currency.get_fx_rates()` fetches current spot USD exchange rates (`https://api.coinbase.com/v2/exchange-rates?currency=USD`) once every 300s and multiplies all historical daily candles (`services.get_historical_candles`) and sparklines uniformly. For a portfolio visual comparing cross-currency assets in one viewer currency (`INR` or `EUR`), it keeps things responsive and free; for historical tax/PnL reporting, we'd ingest historical daily FX rates into Bronze and join by `day` in dbt.
- **Code Anchor:** `dashboard/lakehouse/currency.py:115-144`, `dashboard/lakehouse/services.py:145-161`.
- **Likely Follow-Up:** *Notice normalized `pct_change` charts (`dashboard/lakehouse/services.py:164-193`) — does spot FX bias percentage return curves?* -> **Hint:** A constant spot scalar `(price * fx) / (base * fx)` cancels out mathematically on single-pair cumulative returns!

### `Q100` · *Honest Critique* — Why is `quality/expectations/` empty (`.gitkeep` only), and what does dbt miss today?

- **Spoken Answer:** We planned a dedicated expectations folder (`interview-guide/stage-00-recon-and-plan.md:79`) initially, then consolidated automated assertions directly inside dbt's built-in `dbt/models/schema.yml:1-46` + SQL `reconciliation.sql` (`Box 12`) to avoid maintaining two competing test runners `[Inferred]`. Still, `schema.yml` doesn't test composite uniqueness on `(product_id, day)` in `stg_candles` / `reconciliation`, OHLC invariants (`high >= open`, `high >= close`, `low <= open`, `low <= close`), or `price > 0` row assertions dynamically via `dbt-expectations`.
- **Code Anchor:** `quality/expectations/.gitkeep`, `dbt/models/schema.yml:1-46`, `dbt/models/marts/reconciliation.sql:26-31`.
- **Likely Follow-Up:** *How quickly could you enforce `high >= low` in dbt today without extra packages?* -> **Hint:** Drop a singular `.sql` test file inside `dbt/tests/assert_valid_ohlc.sql` selecting `where high < low or high < open or low > close`!

### `Q101` · *Honest Critique* — Why did `dbt/models/marts/reconciliation.sql:29` pick `> 0.5` (50%) divergence threshold? Isn't 50% way too forgiving?

- **Spoken Answer:** In production financial feeds covering 24×7 cloud ingestion, a 50% threshold would be far too loose — you'd flag >1%–5% gaps (`[Inferred]`). Here, because developers run `producer.py` intermittently on laptops, setting a 50% threshold highlights broken partial days (`DIVERGENT`) cleanly without flagging minor exchange WebSocket timing offsets around UTC midnight on continuous days (`[Inferred]`). Even better would be adding a variable tolerance `var('recon_tolerance_pct', 0.05)` plus `stream_hours_covered` tracking!
- **Code Anchor:** `dbt/models/marts/reconciliation.sql:26-31`.
- **Likely Follow-Up:** *If `official_volume` is `0`, what does line `:29` evaluate to?* -> **Hint:** `nullif(0, 0)` returns `NULL`, comparison `NULL > 0.5` yields `NULL` (false), so `ELSE 'OK'` triggers (`m.my_volume` wouldn't trigger `DIVERGENT`).

### `Q102` · *Honest Critique* — Why isn't `dbt` data freshness tested continuously by Airflow (`dbt_run_dag.py`) or exported to `/metrics/`?

- **Spoken Answer:** While `dbt/models/staging/sources.yml:9-15` configures freshness SLAs (`24h`/`48h` warn, `168h` error), `dbt_run_dag.py` runs only `dbt run >> dbt test` without a `dbt source freshness` task, and `services.get_prometheus_metrics()` checks row counts (`SELECT COUNT(*)`) rather than `MAX(event_time)` lag seconds (`[Inferred]`). Adding `lakehouse_stream_lag_seconds = EXTRACT(EPOCH FROM (NOW() - MAX(ingested_at)))` to `/metrics/` would alert Prometheus within 60 seconds if `producer.py`/`consumer.py` silently died!
- **Code Anchor:** `dbt/models/staging/sources.yml:1-15`, `airflow/dags/dbt_run_dag.py:21-29`, `dashboard/lakehouse/services.py:398-432`.
- **Likely Follow-Up:** *Why didn't Grafana/Prometheus containers ship enabled by default in `docker-compose.yml`?* -> **Hint:** Keeps local laptop RAM footprint lean (`README.md:156`), exposing `/metrics/` cleanly ready to scrape (`Box 15`).

### `Q103` · *Role Focus (Data Engineer)* — If interviewing for a **Data Engineer** role, which 3 technical choices in this project are your strongest talking points?

- **Spoken Answer:** Lead with: (1) **Decoupled At-Least-Once Kafka + Idempotent dbt `ROW_NUMBER()`** (`ingestion/consumer.py` -> `dbt/models/staging/stg_trades.sql:7-9`, explaining why avoiding 2PC/locks in Bronze plus deterministic Silver deduplication wins throughput + replayability); (2) **PostgreSQL-Idiomatic Aggregations & Indexes** (`array_agg(...)[1]` OHLC calculation + dbt `post_hook` composite indexes in `agg_hourly_ohlc.sql`); and (3) **Cross-Source Stream-vs-Batch Completeness QA** (`dbt/models/marts/reconciliation.sql:20-35`, comparing Kafka WebSocket ticks against official Coinbase REST daily candles cleanly).
- **Code Anchor:** `dbt/models/staging/stg_trades.sql:7-9`, `dbt/models/marts/agg_hourly_ohlc.sql:1-21`, `dbt/models/marts/reconciliation.sql:1-35`.
- **Likely Follow-Up:** *Notice you run `dbt run` as a full table rebuild — when does incremental model materialization become essential?* -> **Hint:** Once `raw_trades` exceeds a few million rows, switching `fact_trades` and `agg_hourly_ohlc` to `materialized='incremental'` scanning only `event_time > max(event_time) - interval '2 hours'` avoids rewriting years of history daily.

### `Q104` · *Role Focus (Backend Python / Django)* — If interviewing for a **Python/Django Backend Engineer** role, what code should you open first?

- **Spoken Answer:** Open `dashboard/lakehouse/repository.py`, `currency.py`, `services.py`, and `views.py`! Walk through: (1) SQL-injection allowlisting (`ALLOWED_COUNT_TABLES` + parameterized queries + single-query `ROW_NUMBER()` batching avoiding N+1 loops, `dashboard/lakehouse/repository.py:9-37`, `dashboard/lakehouse/repository.py:157-191`); (2) concurrency-safe lock hygiene running slow external Coinbase FX calls *outside* `threading.Lock` (`dashboard/lakehouse/currency.py:115-144`); (3) unmanaged Django Admin safety (`dashboard/lakehouse/models.py:14`, `dashboard/lakehouse/models.py:42`, `ReadOnlyWarehouseAdmin`); and (4) defensive input clamping, DB-down fallback banners, and `200`/`503` readiness semantics (`dashboard/lakehouse/views.py:7-108`, `dashboard/lakehouse/views.py:313-316`).
- **Code Anchor:** `dashboard/lakehouse/repository.py:9-37`, `dashboard/lakehouse/repository.py:157-191`, `dashboard/lakehouse/currency.py:115-144`, `dashboard/lakehouse/views.py:7-40`, `dashboard/lakehouse/views.py:313-316`.
- **Likely Follow-Up:** *Show me how your Django test suite avoids needing live Postgres or Coinbase network access.* -> **Hint:** `DJANGO_DB_ENGINE=sqlite` + `unittest.mock.patch` on repository/service collaborators (`dashboard/lakehouse/tests.py:31-104`).

### `Q105` · *Role Focus (Platform / SRE)* — If interviewing for an **SRE / Platform Engineer** role, what parts of the repo prove operational rigor?

- **Spoken Answer:** Highlight five reliability details: (1) **Graceful shutdown:** `SIGINT`/`SIGTERM` signal trapping closing blocked sockets (`active_sockets.copy()`) and calling `producer.flush()` (`ingestion/producer.py:169-200`); (2) **Ready/health probes + Prometheus exposition:** `/api/health/` (`200`/`503`) and dependency-free `/metrics/` (`dashboard/lakehouse/services.py:398-432`); (3) **Secret hygiene:** `airflow/dags/alerting.py:34-35` scrubbing URLs out of exception logs plus `.gitignore`/`.env.example` separation; (4) **Reproducible Docker + Compose profiles:** layer-cached `dashboard/Dockerfile` (`collectstatic`, Gunicorn 3 workers, `--timeout 60`), Postgres healthchecks, and `--profile` port conflict prevention; and (5) **Automated CI gates:** Ruff + mocked suites running on every push (`.github/workflows/ci.yml`).
- **Code Anchor:** `ingestion/producer.py:169-200`, `airflow/dags/alerting.py:24-35`, `dashboard/Dockerfile:8-18`, `dashboard/lakehouse/services.py:398-432`.
- **Likely Follow-Up:** *What happens if Gunicorn's `--timeout 60` kills a worker mid-request?* -> **Hint:** Master Gunicorn process spawns a replacement worker cleanly; because views here are strictly read-only GET requests (`SELECT` + public REST GETs), there is zero partial write corruption.

### `Q106` · *Coding / Whiteboard* — If an interviewer asks you to implement `live_api` fallback (`Postgres <=120s` vs `Coinbase Spot`) on a whiteboard, what edge cases must your function handle?

- **Spoken Answer:** You need five guards matching `dashboard/lakehouse/services.py:280-395`: (1) Handle `None` timestamps and naive datetimes lacking `tzinfo` (`ts.replace(tzinfo=UTC)` at `:289-290`); (2) When `source_mode == "coinbase"`, skip querying Postgres points altogether to avoid DB load (`:378`); (3) In `"auto"` mode when Postgres is stale (`> 120s`), call Coinbase Spot (`timeout=3` inside `dashboard/lakehouse/market_feed.py:17`); (4) If Coinbase REST returns `None` (rate-limited/offline), still degrade to stale Postgres rows labeled `"postgres_cached"` rather than `None` (`:361`); and (5) Convert `price`, `bid`, and `ask` uniformly into `target_currency` resolved safely via `resolve_effective_currency` so symbol and value always agree!
- **Code Anchor:** `dashboard/lakehouse/services.py:280-395`, `dashboard/lakehouse/currency.py:82-94`.
- **Likely Follow-Up:** *Why keep `converted_points` populated in `"auto"` mode even when `latest` switches to `"coinbase_ticker"`?* -> **Hint:** Gives `dashboard/lakehouse/templates/lakehouse/live.html:178-184` historical DB context points to plot behind the newest live Coinbase Spot ticks!

### `Q107` · *Behavioral* — Tell me about the hardest bug or tricky integration pitfall you hit (or prevented) while building this pipeline.

- **Spoken Answer:** *(Ground every claim in verified code/commits!)* Two great examples backed directly in our repository: (1) **Coinbase REST column order (`CORRECTIONS.md:121`):** Most market APIs return OHLC arrays `[time, open, high, low, close, volume]`, whereas Coinbase returns `[time, low, high, open, close, volume]`. Explicit tuple unpacking order in `airflow/dags/daily_candles_dag.py:66` prevents silently distorted candlesticks; and (2) **CI across multi-CWD directories (`commit f087e26`, `commit 4a966ee`):** Ruff failed first on `dashboard/manage.py` missing `+x` (`EXE001`) and then on `isort` classifying `alerting` inside `airflow/dags/` inconsistently from repo root — solved permanently in one clean `pyproject.toml:1-3` configuration and verified passing on `main`.
- **Code Anchor:** `airflow/dags/daily_candles_dag.py:66`, `CORRECTIONS.md:121`, `pyproject.toml:1-3`, `.github/workflows/ci.yml:20-26`.
- **Likely Follow-Up:** *How do you catch schema/API quirks like Coinbase column order automatically in tests?* -> **Hint:** Unit test `fetch_pair_candles` against fixture JSON payloads verifying tuple positions `(open_, close, low, high)`, plus `dbt test` / singular OHLC invariant SQL tests (`high >= open` & `low <= close`).

### `Q108` · *Closing* — If given 2 more weeks to turn this portfolio project into an enterprise production release, what would you prioritize?

- **Spoken Answer:** Guided directly by `README.md:154-156` `[From commits/docs]`: (1) Switch dbt marts (`fact_trades`, `agg_hourly_ohlc`) to **incremental models** with PostgreSQL time partitioning (or Snowflake/ClickHouse adapter) + fix `trade_value_usd` via daily FX rates; (2) Upgrade Kafka ingestion to multi-broker MSK / `confluent-kafka` with Kafka volumes, `try/except` producer send resilience, and containerized streaming workers; (3) Lock down `/api/*` + `/metrics/` with API authentication/rate limiting and plug Prometheus + Grafana dashboards (`lakehouse_stream_lag_seconds`) into PagerDuty/Slack via `ALERT_WEBHOOK_URL`; and (4) Add a live Postgres service container + Playwright/smoke check inside `.github/workflows/ci.yml`.
- **Code Anchor:** `README.md:143-156`, `.github/workflows/ci.yml:1-26`.
- **Likely Follow-Up:** *Which of those 4 deliverables gives the biggest immediate operational ROI?* -> **Hint:** `lakehouse_stream_lag_seconds` alerting + `try/except KafkaError` reconnect resilience + containerized consumer/producer `restart: unless-stopped` (turns manual scripts into unattended 24×7 infrastructure!).

---

## Category 10: Approved Architecture Diagram Probes (`Q109`–`Q118`)

*(Synced with [`11-architecture-diagram-explained.md`](11-architecture-diagram-explained.md#7-10-approved-diagram-interview-questions-q109q118).)*

### `Q109` · *Junior* — Trace one live WebSocket trade (`Box 1`) from Coinbase all the way onto `/live/` (`Box 14`).

- **Spoken Answer:** Coinbase pushes a `"match"` JSON frame over `wss://` (`Arrow A`) into `ingestion/producer.py` (`Box 3`), which validates sequence continuity (`SequenceTracker`), logs gaps, and calls `producer.send("trades.raw", data)` (`Arrow B`) into KRaft Kafka (`Box 4`). `ingestion/consumer.py` (`Box 5`) polls under group `trade-loader` (`Arrow C`), type-casts via `parse_trade_record`, and inserts (`Arrow D`) into `public.raw_trades` (`Box 9`) every `BATCH_COMMIT_SIZE` messages. Within seconds, `/live/` (`Box 14`) polls `GET /api/live/` (`Arrow Q`), and Django (`Box 13`) reads those newest Bronze rows directly via `Arrow N` (`<= 120s` fresh), converting to the chosen display currency (`Arrow P` FX rate cache) before Chart.js updates in place.
- **Code Anchor:** `ingestion/producer.py:80-109`, `ingestion/consumer.py:47-93`, `dashboard/lakehouse/repository.py:260-276`, `dashboard/lakehouse/services.py:378-395`.
- **Likely Follow-Up:** *Does that live trade appear in `fact_trades` on `/admin/` immediately too?* -> **Hint:** No! `fact_trades` (`Box 11`) updates only when Airflow `dbt_transform` (`Box 8`) runs `dbt run` (`Arrow J`).

### `Q110` · *Mid* — Point to the two arrows coming OUT of `Box 9` (`Postgres Bronze`) and explain why both exist.

- **Spoken Answer:** `Arrow K` feeds `dbt` Silver views (`Box 10`) for SQL deduplication, type cleansing, and Gold mart builds (`Box 11`) on batch schedules. `Arrow N` lets Django (`Box 13`) read `public.raw_trades` directly for `get_live_stream_snapshot()` (`dashboard/lakehouse/services.py:378`). Both exist intentionally (`[Inferred]`, `Q-Author 3`): batch `dbt run` cannot power sub-second live tickers between daily triggers, yet reading Bronze directly is an intentional trade-off because un-deduplicated Bronze ticks could briefly include rare at-least-once duplicates (`W6`).
- **Code Anchor:** `dbt/models/staging/stg_trades.sql:1-23`, `dashboard/lakehouse/repository.py:260-276`, `dashboard/lakehouse/services.py:378-384`.
- **Likely Follow-Up:** *How do you keep Bronze reads (`Arrow N`) fast as `raw_trades` grows past millions of rows?* -> **Hint:** Composite descending index `idx_raw_trades_product_time (product_id, event_time DESC)` created at `ingestion/consumer.py:29-30` lets `LIMIT 60` scan only the top 60 entries per pair.

### `Q111` · *Mid* — Explain every connection leaving or entering `Box 2` (`Coinbase REST APIs`).

- **Spoken Answer:** `Box 2` serves two completely distinct paths across `Arrow E` and `Arrow P`: (1) **`Arrow E` -> `Box 6` (`daily_candles`)** calls `products/{pair}/candles?granularity=86400` daily (`timeout=30`) to populate authoritative exchange candles in Bronze `raw_candles`; (2) **`Arrow P` -> `Box 13` (`Django`)** serves both live spot fallbacks (`/products/{pair}/ticker`, `timeout=3`) when Postgres has no fresh trades (`> 120s`) and USD FX conversion rates (`/v2/exchange-rates?currency=USD`, cached `300s` under `_FX_LOCK`).
- **Code Anchor:** `airflow/dags/daily_candles_dag.py:58-67`, `dashboard/lakehouse/market_feed.py:12-32`, `dashboard/lakehouse/currency.py:115-144`.
- **Likely Follow-Up:** *What bug existed in the original Nov 25 `README.md` diagram regarding `Arrow E`?* -> **Hint:** The old ASCII drew `◀─daily─`, wrongly suggesting Airflow pushed data *into* Coinbase; data actually flows Coinbase REST -> Airflow (`Arrow E`).

### `Q112` · *Mid* — If Kafka (`Box 4`) crashes for 2 minutes while `producer.py` (`Box 3`) runs, what happens?

- **Spoken Answer:** `producer.py` (`create_producer()`) retries transient broker failures up to `PRODUCER_RETRIES` (`5`, `ingestion/settings.py:32`) under `acks=all`, and logs send failures rather than halting the WebSocket thread silently. However (`W4`), `producer.send(topic, data)` (`ingestion/producer.py:107`) is asynchronous without an `.add_errback(...)` or local dead-letter file spill—if Kafka stays unreachable longer than `kafka-python` retries/buffer timeouts, queued trades drop and WebSocket `SequenceTracker` will log gaps on reconnect (`Q102`). Once Kafka restarts, `consumer.py` (`Box 5`) automatically resumes polling group `trade-loader` cleanly from its last committed offset.
- **Code Anchor:** `ingestion/producer.py:58-66`, `ingestion/producer.py:107`, `ingestion/settings.py:31-32`, `ingestion/consumer.py:60-68`.
- **Likely Follow-Up:** *How would you harden that border between `Box 3` and `Box 4` in production?* -> **Hint:** Attach asynchronous `Future` `.add_errback()` metrics/alerts plus a local JSONL fallback ring buffer, and deploy multi-broker Kafka (`RF=3, min.insync.replicas=2`).

### `Q113` · *Mid* — Why is there a separate `Box 7` (`airflow-db`) instead of storing Airflow metadata in `Box 9` (`warehouse`)?

- **Spoken Answer:** Mixing Airflow's scheduler tables (`dag_run`, `task_instance`, `xcom`) into the analytics warehouse clutters schemas, forces shared DB user privileges across orchestration internals and BI readers, and prevents cleanly resetting orchestration state (`airflow db migrate` / `airflow_db_data` volume) without risking market data (`[Inferred]`). Isolating `airflow-db` as its own `postgres:16` service (`docker-compose.yml:36-49`) also enables `LocalExecutor` parallelism (`docker-compose.yml:66`) rather than Airflow's default single-threaded SQLite DB.
- **Code Anchor:** `docker-compose.yml:36-49`, `docker-compose.yml:57-67`.
- **Likely Follow-Up:** *Notice `docker-compose.yml` uses `AIRFLOW_PG_HOST` / `host.docker.internal` for `warehouse` but `@airflow-db` for metadata—why?* -> **Hint:** Metadata always stays inside the Compose network (`@airflow-db`), whereas local host Postgres runs on port `5432` outside Docker (`host.docker.internal`), avoiding port conflicts unless `--profile docker-postgres` is enabled.

### `Q114` · *Senior* — Compare what happens inside `Box 10` (`Silver`) vs `Box 11` (`Gold`) vs `Box 12` (`Quality Gates`) during `Arrow J`.

- **Spoken Answer:** `Arrow J` triggers `dbt_run >> dbt_test` (`airflow/dags/dbt_run_dag.py:29`). First, `dbt run` compiles `Box 10` (`stg_trades`, `stg_candles`) as PostgreSQL **views** (`+materialized: view`, `dbt/dbt_project.yml:11-12`) deduplicating Bronze via `ROW_NUMBER()` (`ASC` on `trade_id`, `DESC` on daily candle `ingested_at`). Next, `Arrow L` materializes `Box 11` (`dim_pair`, `fact_trades`, `agg_hourly_ohlc`, `agg_daily_volume`, `reconciliation`) as physical **tables** (`+materialized: table`), firing `post_hook` `CREATE INDEX IF NOT EXISTS` statements (`dbt/models/marts/fact_trades.sql:4`, `dbt/models/marts/agg_hourly_ohlc.sql:4`) right after build. Finally, `dbt test` runs 13 assertions (`Box 12`, `dbt/models/schema.yml:1-46`) over `stg_trades`, `stg_candles`, and `dim_pair` (`Arrow M`), triggering `notify_failure` (`Arrow S`) if any assertion returns `> 0` failing rows.
- **Code Anchor:** `airflow/dags/dbt_run_dag.py:21-29`, `dbt/dbt_project.yml:9-14`, `dbt/models/marts/agg_hourly_ohlc.sql:1-7`, `dbt/models/schema.yml:1-46`.
- **Likely Follow-Up:** *Look closely at `Arrow J -> Box 10 -> Box 11 -> Box 12`: what happens if `dbt test` fails after `dbt run` finished?* -> **Hint:** Bad Gold rows remain live in `analytics.*` until fixed (`W13` lack of Write-Audit-Publish staging schema swap).

### `Q115` · *Mid* — Which arrow queries Bronze, which queries Silver, and which queries Gold inside `Box 13` (`Django`)?

- **Spoken Answer:** `Arrow N` queries **Bronze `public.raw_trades`** directly (`dashboard/lakehouse/repository.py:260-278`) for 60 sub-second live stream ticks; `Arrow O` queries **both Silver and Gold**: it queries Silver view **`analytics.stg_candles`** (`dashboard/lakehouse/repository.py:138-154`, `:157-191`, `:291-298`) for daily historical OHLCV candles and 14d/30d normalized returns, and queries **Gold marts** (`analytics.dim_pair`, `analytics.fact_trades`, `analytics.agg_hourly_ohlc`, `analytics.agg_daily_volume`, `analytics.reconciliation`) for pair filters, `/admin/` ORM views (`DimPair`, `FactTrade`), hourly OHLC, volumes, and QA reconciliation.
- **Code Anchor:** `dashboard/lakehouse/repository.py:138-339`, `dashboard/lakehouse/models.py:14-45`.
- **Likely Follow-Up:** *Should Django be querying Silver `stg_candles` directly instead of a Gold `fact_daily_candles` table?* -> **Hint:** Ideally promote daily candles into a Gold `fact_daily_candles` table (indexed on `(product_id, day DESC)`) so BI/API queries hit only Gold and avoid runtime window sorts across Bronze `raw_candles`.

### `Q116` · *Mid* — Walk through how `Arrows R`, `S`, and `T` (`Box 15`) keep operations visibility without heavy APM infrastructure.

- **Spoken Answer:** Instead of adding Celery/Sentry/Prometheus client libraries into containers, observability stays lightweight and zero-extra-dependency: `Arrows R` & `S` attach `notify_failure` (`airflow/dags/alerting.py:24-35`) to both Airflow DAGs, posting Slack/Discord-compatible `{"text": ...}` webhooks (`timeout=5`) on failure while scrubbing exceptions down to `type(exc).__name__` so secret tokens never hit Airflow logs. Meanwhile `Arrow T` exposes `GET /metrics/` (`dashboard/lakehouse/views.py:454-459` -> `dashboard/lakehouse/services.py:398-432`) rendering 6 Prometheus `0.0.4` gauges (`lakehouse_db_up`, Bronze/Gold counts, `lakehouse_reconciliation_ok_ratio`, and status breakdown labels) directly with stdlib Python string formatting.
- **Code Anchor:** `airflow/dags/alerting.py:9-35`, `dashboard/lakehouse/services.py:398-432`, `dashboard/lakehouse/views.py:454-459`.
- **Likely Follow-Up:** *What risk does unauthenticated `GET /metrics/` carry if exposed on the public internet (`W1`)?* -> **Hint:** Internal warehouse volume counts (`raw_trades_total`, `reconciliation_total`) leak freely until protected by internal VPC routing, bearer auth, or reverse-proxy IP allowlisting.

### `Q117` · *Senior* — If Coinbase WebSocket (`Box 1`) stops streaming permanently, what stays green vs turns degraded across `Boxes 9–15`?

- **Spoken Answer:** The batch path stays **green**: `Box 6` (`daily_candles`) keeps pulling official daily candles via `Arrow E`, updating Bronze `raw_candles` (`Box 9`) and Silver `stg_candles` (`Box 10`) so Overview 14d sparklines and Analytics 350d candlesticks keep rendering cleanly. Live tabs (`Box 14`) stay green too: once `raw_trades` (`Arrow N`) ages past `120s`, `services.get_live_stream_snapshot` seamlessly fails over via `Arrow P` to `"coinbase_ticker"` spot prices (`dashboard/lakehouse/services.py:328-346`). Meanwhile on the warehouse side, `/metrics/` (`Arrow T`) drops `lakehouse_reconciliation_ok_ratio` toward `0.0` (`NO_STREAM_DATA` / `DIVERGENT` in `reconciliation.sql`), and after `24h` (`warn_after`) / `168h` (`error_after`), `dbt source freshness` (`dbt/models/staging/sources.yml:8-11`) flags `raw_trades` as stale (if run in `dbt_run_dag.py` — `W7`).
- **Code Anchor:** `dashboard/lakehouse/services.py:328-346`, `dashboard/lakehouse/services.py:378-384`, `dbt/models/marts/reconciliation.sql:26-35`, `dbt/models/staging/sources.yml:8-11`.
- **Likely Follow-Up:** *What happens if **both** PostgreSQL (`Box 9/11`) goes down AND the user visits `/live/` (`Box 14`)?* -> **Hint:** `/api/health/` returns HTTP `503` (`dashboard/lakehouse/views.py:316`), SSR templates display the Postgres alert banner (`dashboard/lakehouse/templates/lakehouse/base.html:340-345`), yet `/api/live/` still fetches live `"coinbase_ticker"` pricing over `Arrow P` while reporting `raw_trades_total: None`!

### `Q118` · *Senior* — Which parts of `Boxes 1–15` are tested in CI (`.github/workflows/ci.yml`), and what diagram arrows does CI intentionally bypass?

- **Spoken Answer:** CI (`lint-and-test`, `.github/workflows/ci.yml:10-26`) installs `requirements.txt` and runs: (1) `ruff check ingestion airflow dashboard` across `Boxes 3, 5, 6, 8, 13, 15`; (2) 6 `ingestion` `unittest` cases validating `parse_pairs`, `SequenceTracker`, `handle_trade_message`, and `parse_trade_record`; and (3) 10 Django `SimpleTestCase` tests (`DJANGO_DB_ENGINE=sqlite`, `dashboard/config/settings.py:65-71`) mocking `repository` SQL queries and Coinbase REST responses (`dashboard/lakehouse/tests.py:1-422`) to verify `currency`, `alerting`, `/metrics/`, `/api/health/` `503`/`200`, and 4-tab views. Intentionally bypassed (`W15`, `Q-Author 15`): zero live Kafka (`Arrows B, C`), zero real Postgres SQL (`Arrows D, F, K, L, M, N, O`), zero `dbt run`/`dbt test` (`Arrow J`), and zero headless JS Chart.js DOM execution (`Arrow Q` client side).
- **Code Anchor:** `.github/workflows/ci.yml:1-26`, `ingestion/tests.py:1-100`, `dashboard/lakehouse/tests.py:1-422`.
- **Likely Follow-Up:** *How would you expand CI coverage cleanly without blowing up PR wait times?* -> **Hint:** Add a `postgres:16` GitHub Actions service container job on `main` (or nightly) executing `dbt run && dbt test` + real `repository.py` SQL tests against ephemeral seeded Bronze rows (`Stage 9`, Days 4–10 roadmap).

---

## New Terms Introduced in Stages 8 & 11

| Term | Plain-English Definition | Analogous Picture | Where Referenced |
|---|---|---|---|
| **N+1 Query Problem** | Firing 1 query to list `N` items and then `N` separate queries inside a loop instead of fetching all `N` in one SQL batch. | Making 9 separate grocery trips for 9 items instead of putting all 9 on one shopping list. | Avoided via `ROW_NUMBER()` in `dashboard/lakehouse/repository.py:157-191` |
| **Idempotency** | Property that running the exact same operation multiple times yields the same clean final state without duplicate corruption. | Pressing an elevator call button five times cleanly calls one elevator once. | `airflow users create ... \|\| true` (`docker-compose.yml:80-82`), `dbt/models/staging/stg_trades.sql` |
| **Cold Start Cache Miss** | Initial state right after process boot before in-memory cache (`_FX_CACHE`) has populated its first response. | Opening a café first thing in the morning before the first pot of coffee has brewed. | `dashboard/lakehouse/currency.py:43`, `dashboard/lakehouse/currency.py:142-144` |
| **Singular dbt Test** | A standalone `.sql` assertion file inside `dbt/tests/` that fails whenever any row violates a cross-column rule (like `high < low`). | A custom quality audit rule checking math across multiple columns at once. | Discussion under `Q100`, `dbt/dbt_project.yml:7` (`test-paths: ["tests"]`) |
| **Write-Audit-Publish (WAP)** | Pattern where data transforms into a staging/temp table, runs quality checks (`audit`), and atomically swaps/publishes only if checks pass. | Tasting soup in a prep pot before pouring it into the serving tureen. | Follow-up contrast to `dbt_run >> dbt_test` in `Q096` & `Q114` |
| **In-Sync Replicas (`ISR`)** | Set of Kafka broker followers caught up with the partition leader that acknowledge `acks=all` writes. | Confirmed backup copies of a ledger synced across branch vaults before stamping "Saved". | `ingestion/producer.py:60-64` (`Q018`) |
| **DAG Chaining (`TriggerDagRunOperator`)** | Separating downstream transforms (`dbt_transform`) into their own unscheduled DAG triggered immediately after ingestion completes. | Finishing morning receiving dock unloading and immediately paging the warehouse assembly shift cleanly. | `airflow/dags/daily_candles_dag.py:111-115` (`Arrow G`) |
| **Lineage Edge (`source()` / `ref()`)** | Declarative Jinja dependency pointer telling dbt which upstream Bronze table or Silver model must run before building downstream models. | Bill-of-materials pointer ensuring steel melts before gears are stamped. | `dbt/models/staging/stg_candles.sql:2`, `dbt/models/marts/reconciliation.sql:8` (`Arrows K` & `L`) |
| **Liveness vs. Readiness Fallback** | Degrading gracefully to alternate external feeds (`coinbase_ticker` or `postgres_cached`) when streaming ticks age out or the DB is disconnected. | Switching to backup battery power and live radio updates when the primary ticker tape pauses. | `dashboard/lakehouse/services.py:328-363` (`Q117`) |

---

**COMPLETE MASTER QUESTION BANK (`Q001`–`Q118`):** Continue to **Stage 9: Honest Weaknesses (`stage-09-honest-weaknesses.md`)**, **Stage 10: Rapid Revision (`stage-10-rapid-revision.md`)**, or **Stage 11: Architecture Diagram Explained (`11-architecture-diagram-explained.md`)**.
