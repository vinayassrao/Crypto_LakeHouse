# Chapter 11: Architecture Diagram Explained (`Boxes 1–15` & `Arrows A–T`)

> **How to use this chapter:** This is the single visual-to-code reference manual for the entire repository. Keep the approved component diagram beside you in an interview, point at any box (`1`–`15`) or arrow (`A`–`T`), and immediately recite what runs inside it, which verbatim code executes it (`file:line`), what breaks if you remove it, and where it shows up in the live UI.

---

## 1. The Approved Master Architecture Diagram

Rendered diagram (locked in Stage 1.5 across all chapters):

![Approved Crypto Lakehouse Component Diagram](assets/diagrams/02-architecture-components.png)

> **Simple Explanation (Explain Like I'm 10):** Read this blueprint from **top to bottom like a five-story factory**. **Floor 1 (top)** is Coinbase outside the building sending live trades (`1`) and daily price books (`2`). **Floor 2** splits the work into two teams: a **green non-stop conveyor belt (`3–5`)** catching live ticks every second, and an **Airflow scheduler office (`6–8`)** collecting nightly snapshots and triggering our cleaner robot. **Floor 3 (blue)** is the PostgreSQL storage vault (`9`) feeding Silver clean views (`10`), Gold summary tables (`11`), and `13` data quality inspectors (`12`). **Floor 4 (bottom)** is our Django storefront (`13`) painting interactive charts (`14`), ringing failure alarms, and sharing vitals with Prometheus (`15`).

**Detailed Explanation (Step-by-Step):**
1. **Zone 1 — External Sources (`Boxes 1–2`):** `Box 1` (`wss://ws-feed.exchange.coinbase.com`, `ingestion/settings.py:27`) streams continuous trades (`Arrow A`), while `Box 2` provides `/candles`, `/ticker`, and `/v2/exchange-rates` (`Arrows E, P`).
2. **Zone 2a — Streaming Lane (`Boxes 3–5`):** `ingestion/producer.py:1-204` (`Box 3`) tracks per-pair sequence gaps with a thread lock and publishes to Kafka (`apache/kafka:3.8.0` KRaft `:9092`, `Box 4`, `Arrow B` with `acks=all`). `ingestion/consumer.py:1-105` (`Box 5`, group `trade-loader`) polls batches (`Arrow C`) and executes SQL `INSERT` batches (`Arrow D`).
3. **Zone 2b — Batch Orchestration (`Boxes 6–8`):** `daily_candles` (`Box 6`, `airflow/dags/daily_candles_dag.py:1-115`) runs `@daily`, unpacks Coinbase arrays, loads `raw_candles` via `execute_values` (`Arrow F`), triggers `dbt_transform` (`Box 8`, `airflow/dags/dbt_run_dag.py:1-29`, `Arrow G`), and both persist scheduler metadata inside `airflow-db` (`Box 7`, `Arrows H, I`).
4. **Zone 3 — Warehouse Medallion & Quality (`Boxes 9–12`):** Raw append-only Bronze tables (`Box 9`) feed Silver deduplication views (`Box 10`: `stg_trades` `ROW_NUMBER` ASC, `stg_candles` DESC, `Arrow K`), indexed Gold marts (`Box 11`: `dim_pair`, `fact_trades`, `agg_hourly_ohlc`, `agg_daily_volume`, `reconciliation`, `Arrow L`), and `13` schema/freshness gates (`Box 12`, `Arrow M`, `dbt/models/schema.yml:1-46`) triggered by `dbt run >> dbt test` (`Arrow J`).
5. **Zone 4 — Web Serving & Observability (`Boxes 13–15`):** `Django + Gunicorn + WhiteNoise` (`Box 13`, `:8000`) queries Bronze (`Arrow N`, `<= 120s` live), Gold/Silver (`Arrow O`), and Coinbase Spot/FX (`Arrow P`) to power 4 Chart.js tabs + JSON APIs + read-only `/admin/` (`Box 14`, `Arrow Q`). Failures post JSON webhooks (`Arrows R, S`, `Box 15`), and Prometheus polls `/metrics/` (`Arrow T`).

<details>
<summary>Canonical Mermaid source (locked in Stage 1.5)</summary>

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

</details>

### How to Read This Diagram in 20 Seconds

1. **Top (`Boxes 1–2`) — External Market Sources:** Live Coinbase Exchange feeds. WebSocket pushes executed trades continuously (**Arrow `A`**), while REST serves daily candles (**Arrow `E`**), spot tickers, and USD FX rates (**Arrow `P`**).
2. **Upper-Left (`Boxes 3–5`) — Streaming Path:** Host Python `producer.py` -> Docker Kafka `trades.raw` (**Arrow `B`**) -> host Python `consumer.py` (**Arrow `C`**) -> Bronze Postgres `raw_trades` (**Arrow `D`**).
3. **Upper-Right (`Boxes 6–8`) — Batch Orchestration:** Airflow (`airflow-db` state via **Arrows `H` & `I`**) pulls daily candles via REST, inserts `raw_candles` (**Arrow `F`**), and chains `dbt_transform` (**Arrow `G`**) to run & test dbt models (**Arrow `J`**).
4. **Center (`Boxes 9–12`) — Warehouse & ELT Medallion:** Immutable Bronze `public.raw_*` -> deduplicated Silver views (**Arrow `K`**) -> indexed Gold mart tables (**Arrow `L`**) verified by 13 dbt quality gates & freshness SLAs (**Arrow `M`**).
5. **Bottom (`Boxes 13–15`) — Serving & Observability:** Django/Gunicorn (`Box 13`) reads **both** Bronze (`Arrow N` for live ticks) and Gold/Silver (`Arrow O` for analytics & reconciliation), enriches live spot & FX (`Arrow P`), renders Chart.js tabs & JSON APIs (`Arrow Q` <-> `Box 14`), fires DAG failure webhooks (`Arrows R & S` -> `Box 15`), and exports Prometheus `/metrics/` (`Arrow T`).

---

## 2. Box-by-Box Reference (`1`–`15`)

---

### Box `1`: Coinbase WebSocket (`wss://ws-feed.exchange.coinbase.com`)

- **Plain-English Job:** External public exchange feed pushing real-time executed `"match"` trade events immediately over persistent `wss://` sockets without HTTP polling.
- **Files / Folders:** Configured in [`ingestion/settings.py:26-27`](../ingestion/settings.py#L26-L27); subscribed in [`ingestion/producer.py:69-77`](../ingestion/producer.py#L69-L77).
- **Verbatim Code + Line Notes:**
  ```python
  # ingestion/settings.py:26-28
  PAIRS = parse_pairs()
  WS_URL = os.getenv("COINBASE_WS_URL", "wss://ws-feed.exchange.coinbase.com")
  WS_MODE = os.getenv("WS_MODE", "single").strip().lower()
  ```
  - `:26`: Loads configured `CRYPTO_PAIRS` (`9` default pairs across `USD`, `EUR`, and `GBP`).
  - `:27`: Sets the Coinbase Exchange public WebSocket URL with `.env` override support (`COINBASE_WS_URL`).
  - `:28`: Controls socket fan-out (`single` multiplexed connection vs `per_pair` worker threads).
- **Where to point in an interview:** Top-left external box when explaining low-latency streaming ingress vs REST polling (`interview-guide/stage-01-foundations.md:47-55`).
- **Live UI Evidence:** Powers downstream live ticks visible in [`assets/screens/02-live-stream.png`](assets/screens/02-live-stream.png) when fresh trades arrive within `120s`.

---

### Box `2`: Coinbase REST APIs (`/candles`, `/ticker`, `/v2/exchange-rates`)

- **Plain-English Job:** Three read-only Coinbase public HTTPS JSON endpoints supplying: (a) daily historical OHLCV bars (`granularity=86400`), (b) instant Bid/Ask spot ticker fallbacks when local streaming is offline (`> 120s`), and (c) live USD exchange rates (`EUR`, `GBP`, `INR`, `JPY`).
- **Files / Folders:** [`airflow/dags/daily_candles_dag.py:58-67`](../airflow/dags/daily_candles_dag.py#L58-L67), [`dashboard/lakehouse/market_feed.py:12-32`](../dashboard/lakehouse/market_feed.py#L12-L32), [`dashboard/lakehouse/currency.py:126-141`](../dashboard/lakehouse/currency.py#L126-L141).
- **Verbatim Code + Line Notes:**
  ```python
  # airflow/dags/daily_candles_dag.py:58-67
  def fetch_pair_candles(session: requests.Session, pair: str) -> list[tuple]:
      """Fetch daily Coinbase candles for a pair in [product_id, ts, low, high, open, close, vol]."""
      url = f"https://api.exchange.coinbase.com/products/{pair}/candles?granularity=86400"
      response = session.get(url, timeout=30)
      response.raise_for_status()
      rows = response.json()
      return [
          (pair, ts, low, high, open_, close, volume)
          for ts, low, high, open_, close, volume in rows
      ]
  ```
  - `:60-62`: Calls Coinbase Exchange REST with a 30s timeout and fails loudly via `raise_for_status()` so Airflow retries handle transient HTTP 5xx/429s.
  - `:64-66`: Explicitly unpacks Coinbase's non-OHLC array order (`[ts, low, high, open, close, volume]`) fixed in [`CORRECTIONS.md:121`](../CORRECTIONS.md#L121).
- **Where to point in an interview:** Top-right external box — emphasize how this **single** external REST box feeds two paths cleanly (`Arrow E` daily batch baseline + `Arrow P` runtime FX/spot enrichment).
- **Live UI Evidence:** Historical 350-day candles in [`assets/screens/03-analytics-ohlc.png`](assets/screens/03-analytics-ohlc.png) and fallback spot meta (`Coinbase Spot · Bid / Ask`) in [`assets/screens/02-live-stream.png`](assets/screens/02-live-stream.png).

---

### Box `3`: Streaming Producer (`ingestion/producer.py`)

- **Plain-English Job:** Long-running host Python worker that connects to Coinbase WebSocket, tracks per-product monotonic sequence numbers under a thread lock, serializes `"match"` frames to JSON, pushes durably to Kafka (`acks=all`), and closes open sockets + flushes Kafka on `SIGINT`/`SIGTERM`.
- **Files / Folders:** [`ingestion/producer.py:1-204`](../ingestion/producer.py#L1-L204), [`ingestion/settings.py:1-33`](../ingestion/settings.py#L1-L33), [`ingestion/tests.py:13-62`](../ingestion/tests.py#L13-L62).
- **Verbatim Code + Line Notes:**
  ```python
  # ingestion/producer.py:29-46
  class SequenceTracker:
      """Thread-safe tracker for per-product Coinbase WebSocket sequence numbers."""

      def __init__(self) -> None:
          """Initialize an empty per-product sequence watermark map and lock."""
          self._last_sequence: dict[str, int] = {}
          self._lock = threading.Lock()

      def observe(self, product_id: str, seq: int | None) -> int:
          """Record sequence number and return gap size (0 if sequential/first, <0 if out-of-order)."""
          if not isinstance(seq, int):
              return 0
          with self._lock:
              prev = self._last_sequence.get(product_id)
              self._last_sequence[product_id] = max(prev, seq) if prev is not None else seq
              if prev is None:
                  return 0
              return seq - prev - 1
  ```
  - `:34-35`: Guards shared `_last_sequence` dictionary with a mutex lock so `WS_MODE=per_pair` threads never race.
  - `:42`: Uses `max(prev, seq)` so delayed/replayed frames never regress the high-water mark.
  - `:45`: Returns positive integer gaps (`> 0`) or negative duplicates/out-of-order frames (`< 0`).
- **Where to point in an interview:** Left streaming ingress box when asked *"What happens on Ctrl+C (`SIGTERM`) or dropped packets?"* (point to `active_sockets.copy()` socket shutdown + `producer.flush()` at `:194-200`).
- **Live UI Evidence:** Upstream feeder for live KPI counts and recent raw trade points in [`assets/screens/02-live-stream.png`](assets/screens/02-live-stream.png).

---

### Box `4`: Kafka Broker (`trades.raw`, KRaft Mode)

- **Plain-English Job:** Single-node Docker `apache/kafka:3.8.0` message broker configured in ZooKeeper-free KRaft mode (`broker,controller`), buffering incoming JSON match trades durably on port `9092` so Postgres outages never drop live WebSocket events.
- **Files / Folders:** [`docker-compose.yml:2-16`](../docker-compose.yml#L2-L16), [`ingestion/settings.py:29-32`](../ingestion/settings.py#L29-L32).
- **Verbatim Code + Line Notes:**
  ```yaml
  # docker-compose.yml:2-16
    kafka:
      image: apache/kafka:3.8.0
      container_name: kafka
      ports:
        - "9092:9092"
      environment:
        KAFKA_NODE_ID: 1
        KAFKA_PROCESS_ROLES: broker,controller
        KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
        KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
        KAFKA_CONTROLLER_LISTENER_NAMES: CONTROLLER
        KAFKA_CONTROLLER_QUORUM_VOTERS: 1@kafka:9093
        KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: PLAINTEXT:PLAINTEXT,CONTROLLER:PLAINTEXT
        KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
        KAFKA_GROUP_INITIAL_REBALANCE_DELAY_MS: 0
  ```
  - `:9-13`: Enables KRaft dual role (`broker,controller`) eliminating any separate ZooKeeper container.
  - `:11`: Advertises `localhost:9092` for host-run `producer.py` / `consumer.py`.
  - `:15-16`: Uses single-broker replication factor `1` and zero initial consumer-group rebalance delay for fast local startup.
- **Where to point in an interview:** Middle streaming buffer box — emphasize decoupling and honest production scaling limits (`RF=1` single point of failure locally -> managed MSK/Confluent Cloud in [`README.md:140`](../README.md#L140)).

---

### Box `5`: Streaming Consumer (`ingestion/consumer.py`)

- **Plain-English Job:** Long-running host Python worker reading `trades.raw` under consumer group `"trade-loader"`, ensuring `public.raw_trades` + composite index exist, skipping malformed poison-pill payloads safely, and batch-committing rows every `BATCH_COMMIT_SIZE` messages.
- **Files / Folders:** [`ingestion/consumer.py:1-105`](../ingestion/consumer.py#L1-L105), [`ingestion/db.py:10-18`](../ingestion/db.py#L10-L18), [`ingestion/settings.py:33`](../ingestion/settings.py#L33), [`ingestion/tests.py:64-97`](../ingestion/tests.py#L64-L97).
- **Verbatim Code + Line Notes:**
  ```python
  # ingestion/consumer.py:80-101
      try:
          with conn.cursor() as cur:
              for msg in consumer:
                  try:
                      row = parse_trade_record(msg.value)
                  except (KeyError, TypeError, ValueError) as exc:
                      logger.warning("Skipping malformed Kafka trade payload: %s", exc)
                      continue

                  cur.execute(INSERT_RAW_TRADE_SQL, row)
                  pending += 1
                  if pending >= BATCH_COMMIT_SIZE:
                      conn.commit()
                      pending = 0
                  logger.info("Inserted trade: %s @ %s", row[2], row[5])
      except KeyboardInterrupt:
          logger.info("Consumer stopped by user.")
      finally:
          if pending > 0 and not conn.closed:
              conn.commit()
          consumer.close()
          conn.close()
  ```
  - `:83-87`: Isolates poison-pill JSON/type errors cleanly instead of crashing and replay-looping on one bad offset.
  - `:90-93`: Flushes transactions every `BATCH_COMMIT_SIZE` rows (default `1` for instant UI feedback, tunable via `CONSUMER_BATCH_SIZE` in [`.env.example:11`](../.env.example#L11)).
  - `:98-101`: Commits trailing uncommitted batch rows and closes both Kafka consumer and psycopg2 connection on exit.
- **Where to point in an interview:** Right end of the streaming pipeline before Postgres — great anchor to explain at-least-once delivery + why dbt handles deduplication downstream (`W6` in Stage 9).
- **Live UI Evidence:** Drives `raw_trades · Postgres` KPI card (`76,433` rows captured) on [`assets/screens/04-pipeline-qa.png`](assets/screens/04-pipeline-qa.png).

---

### Box `6`: Airflow DAG `daily_candles`

- **Plain-English Job:** Scheduled `@daily` batch DAG (`catchup=False`, `is_paused_upon_creation=False`) that creates `public.raw_candles`, pulls up to 350 daily OHLCV bars per pair from Coinbase REST (`time.sleep(1)` polite pacing), batch-inserts via `psycopg2.extras.execute_values`, and triggers `dbt_transform`.
- **Files / Folders:** [`airflow/dags/daily_candles_dag.py:1-115`](../airflow/dags/daily_candles_dag.py#L1-L115), [`docker-compose.yml:51-83`](../docker-compose.yml#L51-L83).
- **Verbatim Code + Line Notes:**
  ```python
  # airflow/dags/daily_candles_dag.py:94-115
  with DAG(
      dag_id="daily_candles",
      start_date=datetime(2026, 1, 1),
      schedule="@daily",
      catchup=False,
      is_paused_upon_creation=False,
      default_args={
          "retries": 2,
          "retry_delay": timedelta(minutes=5),
          "on_failure_callback": notify_failure,
      },
      tags=["crypto-lakehouse", "batch"],
  ) as dag:
      load_candles = PythonOperator(
          task_id="fetch_and_load_candles",
          python_callable=fetch_and_load,
      )
      trigger_dbt = TriggerDagRunOperator(
          task_id="trigger_dbt_transform",
          trigger_dag_id="dbt_transform",
      )
      load_candles >> trigger_dbt
  ```
  - `:98-99`: Prevents backfilling every day since Jan 1, 2026 (`catchup=False`) and avoids manual unpausing on fresh Docker boot (`is_paused_upon_creation=False`).
  - `:101-103`: Retries failed REST/DB runs twice (`5m` backoff) and attaches `notify_failure` webhook alerting.
  - `:111-115`: Event-chains `dbt_transform` immediately after `load_candles` completes.
- **Where to point in an interview:** Batch orchestration entry box — explain why Coinbase REST candles act as the "official exchange ground truth" for daily reconciliation against WebSocket trades (`76,433` trades vs `8,400` candle snapshots in [`assets/screens/04-pipeline-qa.png`](assets/screens/04-pipeline-qa.png)).

---

### Box `7`: Airflow Metadata Database (`airflow-db`)

- **Plain-English Job:** Dedicated `postgres:16` metadata store used internally by Airflow (`LocalExecutor`) to persist DAG schedules, task instance states, XComs, and Admin credentials completely separate from the analytics warehouse.
- **Files / Folders:** [`docker-compose.yml:36-49`](../docker-compose.yml#L36-L49), [`docker-compose.yml:65-67`](../docker-compose.yml#L65-L67).
- **Verbatim Code + Line Notes:**
  ```yaml
  # docker-compose.yml:36-49
    airflow-db:
      image: postgres:16
      container_name: airflow-db
      environment:
        POSTGRES_USER: airflow
        POSTGRES_PASSWORD: airflow
        POSTGRES_DB: airflow
      volumes:
        - airflow_db_data:/var/lib/postgresql/data
      healthcheck:
        test: ["CMD-SHELL", "pg_isready -U airflow -d airflow"]
        interval: 5s
        timeout: 5s
        retries: 10
  ```
  - `:45-49`: Exposes container healthcheck so `airflow` (`depends_on` `:57-59`) waits until metadata Postgres accepts connections before running `airflow db migrate`.
  - `:44` / `:109`: Persists DAG run history in named volume `airflow_db_data` across container restarts.
- **Where to point in an interview:** Small Postgres database box attached only to Airflow — highlights clean blast-radius separation (recreating `airflow-db` never touches market data in `warehouse`) and why `LocalExecutor` replaces SQLite `SequentialExecutor`.

---

### Box `8`: Airflow DAG `dbt_transform`

- **Plain-English Job:** Unscheduled manual/triggered DAG (`schedule=None`) running inside a custom Airflow image containing `dbt-postgres` that executes `dbt run --profiles-dir . >> dbt test --profiles-dir .` on bind-mounted `./dbt`.
- **Files / Folders:** [`airflow/Dockerfile:1-3`](../airflow/Dockerfile#L1-L3), [`airflow/dags/dbt_run_dag.py:1-29`](../airflow/dags/dbt_run_dag.py#L1-L29), [`docker-compose.yml:51-77`](../docker-compose.yml#L51-L77).
- **Verbatim Code + Line Notes:**
  ```python
  # airflow/dags/dbt_run_dag.py:8-29
  with DAG(
      dag_id="dbt_transform",
      start_date=datetime(2026, 1, 1),
      schedule=None,
      catchup=False,
      is_paused_upon_creation=False,
      default_args={
          "retries": 1,
          "retry_delay": timedelta(minutes=2),
          "on_failure_callback": notify_failure,
      },
      tags=["crypto-lakehouse", "dbt"],
  ) as dag:
      dbt_run = BashOperator(
          task_id="dbt_run",
          bash_command="cd /opt/airflow/dbt && dbt run --profiles-dir .",
      )
      dbt_test = BashOperator(
          task_id="dbt_test",
          bash_command="cd /opt/airflow/dbt && dbt test --profiles-dir .",
      )
      dbt_run >> dbt_test
  ```
  - `:11`: `schedule=None` lets `daily_candles` trigger it dynamically OR lets an operator trigger transforms manually on demand without re-scraping Coinbase.
  - `:23, 27`: Passes `--profiles-dir .` so container dbt reads bind-mounted `/opt/airflow/dbt/profiles.yml` directly.
  - `:29`: Enforces `dbt_run >> dbt_test` sequencing (though note `W13`: live mart tables are updated before tests inspect them — no Write-Audit-Publish staging swap yet).
- **Where to point in an interview:** Second Airflow box — walk directly down `Arrow J` into `dbt Silver/Gold` when explaining batch ELT automation.

---

### Box `9`: Postgres Bronze Layer (`public.raw_trades` & `public.raw_candles`)

- **Plain-English Job:** Append-only PostgreSQL `public` landing tables preserving raw streaming trades and raw REST daily candle snapshots alongside composite `(product_id, time DESC)` B-tree indexes, running on either local Postgres (`host.docker.internal:5432`) or optional Compose `--profile docker-postgres`.
- **Files / Folders:** [`ingestion/consumer.py:18-31`](../ingestion/consumer.py#L18-L31), [`airflow/dags/daily_candles_dag.py:25-38`](../airflow/dags/daily_candles_dag.py#L25-L38), [`docker-compose.yml:18-34`](../docker-compose.yml#L18-L34).
- **Verbatim Code + Line Notes:**
  ```sql
  -- ingestion/consumer.py:19-30
      CREATE TABLE IF NOT EXISTS raw_trades (
          trade_id    BIGINT,
          sequence    BIGINT,
          product_id  TEXT,
          side        TEXT,
          size        DOUBLE PRECISION,
          price       DOUBLE PRECISION,
          event_time  TIMESTAMPTZ,
          ingested_at TIMESTAMPTZ DEFAULT now()
      );
      CREATE INDEX IF NOT EXISTS idx_raw_trades_product_time
          ON raw_trades (product_id, event_time DESC);
  ```
  - `:20-26`: Deliberately omits `PRIMARY KEY` / `UNIQUE` constraints so high-speed append writes never stall on uniqueness conflicts (`dbt` Silver deduplicates downstream).
  - `:27`: `ingested_at TIMESTAMPTZ DEFAULT now()` records warehouse arrival time used by dbt freshness SLAs and dedup tie-breaking.
  - `:29-30`: Composite descending index optimizes `WHERE product_id = %s ORDER BY event_time DESC LIMIT %s`.
- **Where to point in an interview:** Leftmost warehouse cylinder — explain **both** outgoing read paths: `Arrow K` (`dbt` Silver ELT) **and** `Arrow N` (Django low-latency live reads).
- **Live UI Evidence:** `raw_trades` (`76,433`) and `raw_candles` (`8,400`) top KPI cards on [`assets/screens/04-pipeline-qa.png`](assets/screens/04-pipeline-qa.png), plus Prometheus counts on [`assets/screens/05-prometheus-metrics.png`](assets/screens/05-prometheus-metrics.png).

---

### Box `10`: dbt Silver Views (`analytics.stg_trades` & `analytics.stg_candles`)

- **Plain-English Job:** Virtual SQL views (`+materialized: view`) in the `analytics` schema that strip invalid prices/sizes/volumes and deterministically deduplicate Bronze append-only rows using SQL window function `ROW_NUMBER()`.
- **Files / Folders:** [`dbt/dbt_project.yml:9-12`](../dbt/dbt_project.yml#L9-L12), [`dbt/models/staging/stg_trades.sql:1-23`](../dbt/models/staging/stg_trades.sql#L1-L23), [`dbt/models/staging/stg_candles.sql:1-23`](../dbt/models/staging/stg_candles.sql#L1-L23), [`dbt/models/staging/sources.yml:1-15`](../dbt/models/staging/sources.yml#L1-L15).
- **Verbatim Code + Line Notes:**
  ```sql
  -- dbt/models/staging/stg_trades.sql:4-23
  deduped as (
      select
          *,
          row_number() over (
              partition by trade_id order by ingested_at
          ) as rn
      from source
  )
  select
      trade_id,
      product_id,
      side,
      size,
      price,
      event_time,
      cast(event_time as date) as trade_date
  from deduped
  where rn = 1
    and price > 0
    and size > 0
  ```
  - `:7-9`: Keeps earliest arrival per `trade_id` (`order by ingested_at`), neutralizing Kafka at-least-once duplicate inserts. *(Contrast with [`dbt/models/staging/stg_candles.sql:8-9`](../dbt/models/staging/stg_candles.sql#L8-L9), which orders `ingested_at desc` so the newest intraday candle snapshot supersedes stale earlier fetches.)*
  - `:22-23`: Filters out corrupt `<= 0` prices or sizes before Gold marts read them.
- **Where to point in an interview:** Middle warehouse tier — highlight the contrasting `ASC` (immutable trade events) vs `DESC` (mutable candle snapshots) `ROW_NUMBER()` sort directions and explain why [`dashboard/lakehouse/repository.py:144`](../dashboard/lakehouse/repository.py#L144) also reads `analytics.stg_candles` directly!
- **Live UI Evidence:** Powers the 350-day candlestick chart on [`assets/screens/03-analytics-ohlc.png`](assets/screens/03-analytics-ohlc.png) and Overview 14-day sparklines on [`assets/screens/01-overview.png`](assets/screens/01-overview.png).

---

### Box `11`: dbt Gold Marts (`analytics.*` Indexed Analytics Tables)

- **Plain-English Job:** Five materialized PostgreSQL tables (`+materialized: table`) serving fast dashboard analytics, Admin inspection, OHLC candlestick bars, daily volumes, and stream-vs-exchange quality audits—automatically re-indexed right after every `dbt run` via `post_hook`.
- **Files / Folders:** [`dbt/dbt_project.yml:13-14`](../dbt/dbt_project.yml#L13-L14), [`dbt/models/marts/dim_pair.sql:1-10`](../dbt/models/marts/dim_pair.sql#L1-L10), [`dbt/models/marts/fact_trades.sql:1-21`](../dbt/models/marts/fact_trades.sql#L1-L21), [`dbt/models/marts/agg_hourly_ohlc.sql:1-21`](../dbt/models/marts/agg_hourly_ohlc.sql#L1-L21), [`dbt/models/marts/agg_daily_volume.sql:1-10`](../dbt/models/marts/agg_daily_volume.sql#L1-L10), [`dbt/models/marts/reconciliation.sql:1-35`](../dbt/models/marts/reconciliation.sql#L1-L35).
- **Verbatim Code + Line Notes:**
  ```sql
  -- dbt/models/marts/agg_hourly_ohlc.sql:1-21
  {{
      config(
          post_hook=[
              "CREATE INDEX IF NOT EXISTS idx_agg_hourly_ohlc_product_hour ON {{ this }} (product_id, hour DESC)"
          ]
      )
  }}

  -- Postgres has no first()/last() ordered aggregate; array_agg(...)[1]
  -- picks the earliest and latest trade price within each hour bucket.
  select
      product_id,
      date_trunc('hour', event_time)                 as hour,
      (array_agg(price order by event_time asc))[1]  as open,
      max(price)                                     as high,
      min(price)                                     as low,
      (array_agg(price order by event_time desc))[1] as close,
      sum(size)                                      as volume,
      count(*)                                       as trade_count
  from {{ ref('stg_trades') }}
  group by 1, 2
  ```
  - `:3-5`: Recreates the `(product_id, hour DESC)` index automatically because dbt drops/rebuilds `+materialized: table` targets each run.
  - `:14, 17`: Uses PostgreSQL 1-based ordered `array_agg(...)[1]` (`asc` = open, `desc` = close), computing clean hourly candlesticks natively in SQL.
- **Where to point in an interview:** Rightmost Gold warehouse tier — mention all 5 mart tables plus [`dbt/models/marts/reconciliation.sql:26-35`](../dbt/models/marts/reconciliation.sql#L26-L35) (`NO_STREAM_DATA` / `DIVERGENT` / `OK` with `NULLIF(..., 0)` guard).
- **Live UI Evidence:** Drives Overview KPI cards (`fact_trades` = `5,990`), `Hourly OHLC` mode ([`assets/screens/07-analytics-hourly-toggle.png`](assets/screens/07-analytics-hourly-toggle.png)), and Reconciliation Health ([`assets/screens/04-pipeline-qa.png`](assets/screens/04-pipeline-qa.png)).

---

### Box `12`: dbt Quality Gates (`13` Schema Tests + Source Freshness)

- **Plain-English Job:** Automated SQL assertion suite validating schema uniqueness, non-null invariants, and allowed quote currency codes after builds (`schema.yml`), paired with Bronze SLA staleness thresholds (`sources.yml`).
- **Files / Folders:** [`dbt/models/schema.yml:1-46`](../dbt/models/schema.yml#L1-L46), [`dbt/models/staging/sources.yml:1-15`](../dbt/models/staging/sources.yml#L1-L15).
- **Verbatim Code + Line Notes:**
  ```yaml
  # dbt/models/schema.yml:32-46
    - name: dim_pair
      columns:
        - name: product_id
          tests:
            - unique
            - not_null
        - name: base_currency
          tests:
            - not_null
        - name: quote_currency
          tests:
            - not_null
            - accepted_values:
                arguments:
                  values: ["USD", "EUR", "GBP", "USDC", "USDT", "BTC", "ETH"]
  ```
  - Total test count in `schema.yml`: **`5`** on `stg_trades` (`trade_id` unique + not_null, `price`/`size`/`product_id` not_null) + **`3`** on `stg_candles` (`product_id`/`day`/`volume` not_null) + **`5`** above on `dim_pair` = **`13` tests**.
  - Paired with [`dbt/models/staging/sources.yml:8-15`](../dbt/models/staging/sources.yml#L8-L15) (`warn_after: 24h/48h`, `error_after: 168h` on `ingested_at`).
- **Where to point in an interview:** Top-right quality badge off Gold — explain both the 13 active gates **and** honest gaps (`W7` no dbt freshness step invoked in `dbt_run_dag.py`, no composite uniqueness test on `(product_id, day)` in `stg_candles` or `high >= low` singular tests).

---

### Box `13`: Django + Gunicorn + WhiteNoise Serving Layer

- **Plain-English Job:** Structured Python web application container (`crypto-lakehouse-dashboard:latest`, port `8000`, 3 Gunicorn workers, compressed static assets via `WhiteNoise`) cleanly layered into `views` -> `services` -> `repository` / `currency` / `market_feed` + unmanaged Read-Only ORM models (`managed = False`).
- **Files / Folders:** [`dashboard/Dockerfile:1-18`](../dashboard/Dockerfile#L1-L18), [`dashboard/config/settings.py:34-109`](../dashboard/config/settings.py#L34-L109), [`dashboard/config/urls.py:1-7`](../dashboard/config/urls.py#L1-L7), [`dashboard/lakehouse/urls.py:1-23`](../dashboard/lakehouse/urls.py#L1-L23), [`dashboard/lakehouse/views.py:1-459`](../dashboard/lakehouse/views.py#L1-L459), [`dashboard/lakehouse/services.py:1-432`](../dashboard/lakehouse/services.py#L1-L432), [`dashboard/lakehouse/repository.py:1-339`](../dashboard/lakehouse/repository.py#L1-L339), [`dashboard/lakehouse/currency.py:1-144`](../dashboard/lakehouse/currency.py#L1-L144), [`dashboard/lakehouse/market_feed.py:1-32`](../dashboard/lakehouse/market_feed.py#L1-L32), [`dashboard/lakehouse/models.py:1-50`](../dashboard/lakehouse/models.py#L1-L50), [`dashboard/lakehouse/admin.py:1-46`](../dashboard/lakehouse/admin.py#L1-L46), [`dashboard/lakehouse/templatetags/lakehouse_extras.py:1-67`](../dashboard/lakehouse/templatetags/lakehouse_extras.py#L1-L67).
- **Verbatim Code + Line Notes:**
  ```python
  # dashboard/lakehouse/repository.py:9-25
  ALLOWED_COUNT_TABLES = frozenset(
      {
          "public.raw_trades",
          "public.raw_candles",
          "analytics.fact_trades",
          "analytics.reconciliation",
      }
  )


  def fetch_dicts(sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
      """Execute a parameterized SQL query and return rows as dictionaries."""
      with connection.cursor() as cursor:
          cursor.execute(sql, params)
          columns = [col[0] for col in cursor.description]
          return [dict(zip(columns, row)) for row in cursor.fetchall()]
  ```
  - `:9-16`: Uses an explicit Python `frozenset` allowlist before interpolating table names into `SELECT COUNT(*)` (`safe_count`, `:27-37`), blocking SQL injection cleanly.
  - `:19-24`: Enforces parameterized tuple bindings (`%s`) for every filter value across `repository.py`.
  - [`dashboard/Dockerfile:18`](../dashboard/Dockerfile#L18): Boots `python manage.py migrate --noinput && gunicorn config.wsgi:application --bind 0.0.0.0:8000 --workers 3 --timeout 60`.
- **Where to point in an interview:** Core application server hub — explain SQL parameterization, N+1 batching (`get_multi_pair_candle_rows` via `ROW_NUMBER()` at [`dashboard/lakehouse/repository.py:157-191`](../dashboard/lakehouse/repository.py#L157-L191)), and why analytic models keep `managed = False` (`dashboard/lakehouse/models.py:14, 42`).

---

### Box `14`: Browser UI + Chart.js 4.4.4 & Read-Only `/admin/`

- **Plain-English Job:** Warm sand/cream server-rendered 4-tab web interface (`Overview`, `Live Stream`, `Analytics & OHLC`, `Pipeline & QA`) enhanced with Chart.js `4.4.4`, `AbortController`-protected `fetch()` polling, custom canvas candlestick `wickPlugin`, and URL state sync (`history.replaceState`), plus Django's read-only `/admin/` portal.
- **Files / Folders:** [`dashboard/lakehouse/templates/lakehouse/base.html:1-358`](../dashboard/lakehouse/templates/lakehouse/base.html#L1-L358), [`dashboard/lakehouse/templates/lakehouse/overview.html:1-236`](../dashboard/lakehouse/templates/lakehouse/overview.html#L1-L236), [`dashboard/lakehouse/templates/lakehouse/live.html:1-222`](../dashboard/lakehouse/templates/lakehouse/live.html#L1-L222), [`dashboard/lakehouse/templates/lakehouse/analytics.html:1-365`](../dashboard/lakehouse/templates/lakehouse/analytics.html#L1-L365), [`dashboard/lakehouse/templates/lakehouse/pipeline.html:1-95`](../dashboard/lakehouse/templates/lakehouse/pipeline.html#L1-L95).
- **Verbatim Code + Line Notes:**
  ```javascript
  // dashboard/lakehouse/templates/lakehouse/analytics.html:116-143
    const wickPlugin = {
      id: "candlestickWicks",
      afterDatasetsDraw(chart) {
        const { ctx, chartArea, scales: { y } } = chart;
        const meta = chart.getDatasetMeta(0);
        if (!meta || !meta.data || !chartArea) return;
        ctx.save();
        ctx.beginPath();
        ctx.rect(
          chartArea.left,
          chartArea.top,
          chartArea.right - chartArea.left,
          chartArea.bottom - chartArea.top
        );
        ctx.clip();
        meta.data.forEach((bar, i) => {
          const pt = series[i];
          if (!pt) return;
          ctx.strokeStyle = pt.close >= pt.open ? "#7c967a" : "#c46e42";
          ctx.lineWidth = 1.4;
          ctx.beginPath();
          ctx.moveTo(bar.x, y.getPixelForValue(pt.high));
          ctx.lineTo(bar.x, y.getPixelForValue(pt.low));
          ctx.stroke();
        });
        ctx.restore();
      }
    };
  ```
  - `:124-130`: Clips drawing canvas strictly to `chartArea` so tall price wicks never overflow axis headers.
  - `:134-139`: Draws green (`#7c967a`) or terracotta (`#c46e42`) high-to-low vertical wicks centered on each Chart.js floating `[open, close]` bar.
- **Where to point in an interview:** Bottom-center user-facing box — show interviewers zero Node.js/Webpack build bloat while still delivering smooth client-side chart updates!
- **Live UI Evidence:** All 4 tabs + Admin login captured directly in [`01-overview.png`](assets/screens/01-overview.png), [`02-live-stream.png`](assets/screens/02-live-stream.png), [`03-analytics-ohlc.png`](assets/screens/03-analytics-ohlc.png), [`06-admin-login.png`](assets/screens/06-admin-login.png), and [`07-analytics-hourly-toggle.png`](assets/screens/07-analytics-hourly-toggle.png).

---

### Box `15`: Observability (Failure Webhooks & Prometheus Scraper)

- **Plain-English Job:** Passive alerting & monitoring sinks watching pipeline health: external incoming webhooks receiving JSON POST failure messages (`ALERT_WEBHOOK_URL`) from Airflow DAGs, plus any Prometheus scraper polling Django's `0.0.4` `/metrics/` endpoint.
- **Files / Folders:** [`airflow/dags/alerting.py:1-35`](../airflow/dags/alerting.py#L1-L35), [`dashboard/lakehouse/services.py:398-432`](../dashboard/lakehouse/services.py#L398-L432), [`dashboard/lakehouse/views.py:454-459`](../dashboard/lakehouse/views.py#L454-L459), [`dashboard/lakehouse/urls.py:22`](../dashboard/lakehouse/urls.py#L22).
- **Verbatim Code + Line Notes:**
  ```python
  # dashboard/lakehouse/services.py:398-432 (excerpt :403-431)
      lines = [
          "# HELP lakehouse_db_up Whether warehouse PostgreSQL is reachable (1=up, 0=down).",
          "# TYPE lakehouse_db_up gauge",
          f"lakehouse_db_up {db_up}",
          "# HELP lakehouse_raw_trades_total Total rows in public.raw_trades.",
          "# TYPE lakehouse_raw_trades_total gauge",
          f"lakehouse_raw_trades_total {counts['raw_trades'] or 0}",
          "# HELP lakehouse_raw_candles_total Total rows in public.raw_candles.",
          "# TYPE lakehouse_raw_candles_total gauge",
          f"lakehouse_raw_candles_total {counts['raw_candles'] or 0}",
          "# HELP lakehouse_fact_trades_total Total rows in analytics.fact_trades.",
          "# TYPE lakehouse_fact_trades_total gauge",
          f"lakehouse_fact_trades_total {counts['fact_trades'] or 0}",
      ]

      if status["db_connected"]:
          recon = get_reconciliation_health()
          lines.extend(
              [
                  "# HELP lakehouse_reconciliation_ok_ratio Share of streamed days marked OK (0-1).",
                  "# TYPE lakehouse_reconciliation_ok_ratio gauge",
                  f"lakehouse_reconciliation_ok_ratio {recon['ok_pct'] / 100.0:.4f}",
                  "# HELP lakehouse_reconciliation_total Reconciliation row counts by status.",
                  "# TYPE lakehouse_reconciliation_total gauge",
                  f'lakehouse_reconciliation_total{{status="OK"}} {recon["OK"]}',
                  f'lakehouse_reconciliation_total{{status="DIVERGENT"}} {recon["DIVERGENT"]}',
                  f'lakehouse_reconciliation_total{{status="NO_STREAM_DATA"}} {recon["NO_STREAM_DATA"]}',
              ]
          )
  ```
  - `:403-416`: Always emits connectivity and table counts (even if DB is down -> `lakehouse_db_up 0`).
  - `:418-431`: Appends 2 reconciliation quality gauges (`lakehouse_reconciliation_ok_ratio` and labeled `lakehouse_reconciliation_total{status=...}`) only when Postgres responds cleanly.
- **Where to point in an interview:** Bottom-right box — emphasize **security hygiene** in [`airflow/dags/alerting.py:33-35`](../airflow/dags/alerting.py#L33-L35) (logging `type(exc).__name__` instead of full exception URLs so Slack/Discord webhook tokens never leak into Airflow logs) and zero-dependency stdlib metrics formatting.
- **Live UI Evidence:** Exact live text exposition captured at [`assets/screens/05-prometheus-metrics.png`](assets/screens/05-prometheus-metrics.png).

---

## 3. Arrow-by-Arrow Reference (`A`–`T`)

Every single labeled connection in `02-architecture-components.png` is proven below with its protocol/payload format plus exact **SEND** and **RECEIVE** code from the repository.

### Arrow `A`: `[1] Coinbase WebSocket` ──`match JSON`──▶ `[3] ingestion/producer.py`

- **Route & Payload:** Persistent `wss://ws-feed.exchange.coinbase.com` TLS WebSocket streaming UTF-8 JSON `"type": "match"` trade frames (`trade_id`, `sequence`, `product_id`, `side`, `size`, `price`, `time`).
- **SEND (`producer` subscription request — [`ingestion/producer.py:69-77`](../ingestion/producer.py#L69-L77)):**
  ```python
  def build_subscribe_payload(pairs: list[str]) -> str:
      """Build Coinbase WebSocket matches subscription JSON payload."""
      return json.dumps(
          {
              "type": "subscribe",
              "product_ids": pairs,
              "channels": ["matches"],
          }
      )
  ```
- **RECEIVE ([`ingestion/producer.py:87-92, 126-135`](../ingestion/producer.py#L87-L135)):**
  ```python
      data = json.loads(raw_message)
      if data.get("type") != "match":
          return False

      product_id = data["product_id"]
      gap = tracker.observe(product_id, data.get("sequence"))
  ```

### Arrow `B`: `[3] ingestion/producer.py` ──`JSON acks=all`──▶ `[4] Kafka (trades.raw)`

- **Route & Payload:** TCP Kafka protocol to `KAFKA_BOOTSTRAP_SERVERS` (`localhost:9092`), writing UTF-8 encoded JSON messages to topic `trades.raw` with `acks="all"` and up to `retries=5`.
- **SEND ([`ingestion/producer.py:58-66, 107`](../ingestion/producer.py#L58-L107)):**
  ```python
  def create_producer() -> KafkaProducer:
      """Create a KafkaProducer serialized as UTF-8 JSON with configured durability."""
      acks: str | int = int(PRODUCER_ACKS) if PRODUCER_ACKS.isdigit() else PRODUCER_ACKS
      return KafkaProducer(
          bootstrap_servers=BOOTSTRAP_SERVERS,
          acks=acks,
          retries=PRODUCER_RETRIES,
          value_serializer=lambda v: json.dumps(v).encode("utf-8"),
      )
  # ... line 107 inside handle_trade_message:
      producer.send(topic, data)
  ```
- **RECEIVE ([`docker-compose.yml:5-11`](../docker-compose.yml#L5-L11)):**
  ```yaml
      ports:
        - "9092:9092"
      environment:
        KAFKA_NODE_ID: 1
        KAFKA_PROCESS_ROLES: broker,controller
        KAFKA_LISTENERS: PLAINTEXT://:9092,CONTROLLER://:9093
        KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
  ```

### Arrow `C`: `[4] Kafka (trades.raw)` ──`consumer poll`──▶ `[5] ingestion/consumer.py`

- **Route & Payload:** Consumer group `"trade-loader"` polls UTF-8 JSON bytes from `trades.raw` starting at `"earliest"` if no committed group offset exists, deserializing back into Python dicts.
- **SEND (Kafka broker topic advertised on `:9092` — [`ingestion/settings.py:29-30`](../ingestion/settings.py#L29-L30)):**
  ```python
  TOPIC = os.getenv("KAFKA_TOPIC_TRADES", "trades.raw")
  BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
  ```
- **RECEIVE ([`ingestion/consumer.py:60-68, 82-84`](../ingestion/consumer.py#L60-L84)):**
  ```python
  def create_consumer() -> KafkaConsumer:
      """Create a KafkaConsumer reading JSON trade messages from the trades topic."""
      return KafkaConsumer(
          TOPIC,
          bootstrap_servers=BOOTSTRAP_SERVERS,
          value_deserializer=lambda m: json.loads(m.decode("utf-8")),
          auto_offset_reset="earliest",
          group_id="trade-loader",
      )
  ```

### Arrow `D`: `[5] ingestion/consumer.py` ──`INSERT raw_trades`──▶ `[9] Postgres Bronze`

- **Route & Payload:** PostgreSQL wire protocol (`psycopg2`, `PG_HOST:5432`) inserting 7 validated trade columns per message into `public.raw_trades`, committing every `BATCH_COMMIT_SIZE`.
- **SEND ([`ingestion/consumer.py:33-37, 89-93`](../ingestion/consumer.py#L33-L93)):**
  ```python
  INSERT_RAW_TRADE_SQL = """
      INSERT INTO raw_trades (
          trade_id, sequence, product_id, side, size, price, event_time
      ) VALUES (%s, %s, %s, %s, %s, %s, %s)
  """
  # ... executed at :89-93:
                  cur.execute(INSERT_RAW_TRADE_SQL, row)
                  pending += 1
                  if pending >= BATCH_COMMIT_SIZE:
                      conn.commit()
                      pending = 0
  ```
- **RECEIVE ([`ingestion/consumer.py:18-30`](../ingestion/consumer.py#L18-L30) target schema on Postgres `warehouse`):**
  ```sql
      CREATE TABLE IF NOT EXISTS raw_trades (
          trade_id    BIGINT,
          sequence    BIGINT,
          product_id  TEXT,
          side        TEXT,
          size        DOUBLE PRECISION,
          price       DOUBLE PRECISION,
          event_time  TIMESTAMPTZ,
          ingested_at TIMESTAMPTZ DEFAULT now()
      );
      CREATE INDEX IF NOT EXISTS idx_raw_trades_product_time
          ON raw_trades (product_id, event_time DESC);
  ```

### Arrow `E`: `[2] Coinbase REST APIs` ──`GET candles`──▶ `[6] Airflow: daily_candles`

- **Route & Payload:** Outbound `HTTPS GET` using pooled `requests.Session` (timeout `30s`) returning JSON array-of-arrays `[time, low, high, open, close, volume]` per pair (`granularity=86400`), paced `1s` apart.
- **SEND (external Coinbase Exchange `/candles` HTTP endpoint requested at [`airflow/dags/daily_candles_dag.py:60-61`](../airflow/dags/daily_candles_dag.py#L60-L61)):**
  ```python
      url = f"https://api.exchange.coinbase.com/products/{pair}/candles?granularity=86400"
      response = session.get(url, timeout=30)
  ```
- **RECEIVE ([`airflow/dags/daily_candles_dag.py:62-67, 79, 89`](../airflow/dags/daily_candles_dag.py#L62-L89)):**
  ```python
      response.raise_for_status()
      rows = response.json()
      return [
          (pair, ts, low, high, open_, close, volume)
          for ts, low, high, open_, close, volume in rows
      ]
  ```

### Arrow `F`: `[6] Airflow: daily_candles` ──`INSERT raw_candles`──▶ `[9] Postgres Bronze`

- **Route & Payload:** Multi-row PostgreSQL batch insert via `psycopg2.extras.execute_values` converting Unix epoch integers cleanly via SQL `to_timestamp(%s)` into `public.raw_candles`.
- **SEND ([`airflow/dags/daily_candles_dag.py:40-44, 80-87`](../airflow/dags/daily_candles_dag.py#L40-L87)):**
  ```python
  INSERT_CANDLES_TEMPLATE = """
      INSERT INTO raw_candles (
          product_id, candle_time, low, high, open, close, volume
      ) VALUES %s
  """
  # ... batched per pair at :81-87:
                      execute_values(
                          cur,
                          INSERT_CANDLES_TEMPLATE,
                          records,
                          template="(%s, to_timestamp(%s), %s, %s, %s, %s, %s)",
                      )
                      conn.commit()
  ```
- **RECEIVE ([`airflow/dags/daily_candles_dag.py:25-38`](../airflow/dags/daily_candles_dag.py#L25-L38)):**
  ```sql
      CREATE TABLE IF NOT EXISTS raw_candles (
          product_id  TEXT,
          candle_time TIMESTAMPTZ,
          low         DOUBLE PRECISION,
          high        DOUBLE PRECISION,
          open        DOUBLE PRECISION,
          close       DOUBLE PRECISION,
          volume      DOUBLE PRECISION,
          ingested_at TIMESTAMPTZ DEFAULT now()
      );
      CREATE INDEX IF NOT EXISTS idx_raw_candles_product_time
          ON raw_candles (product_id, candle_time DESC);
  ```

### Arrow `G`: `[6] Airflow: daily_candles` ──`TriggerDagRun`──▶ `[8] Airflow: dbt_transform`

- **Route & Payload:** Internal Airflow scheduler hand-off creating a `dag_run` record for `dbt_transform` immediately after `fetch_and_load_candles` succeeds.
- **SEND ([`airflow/dags/daily_candles_dag.py:111-115`](../airflow/dags/daily_candles_dag.py#L111-L115)):**
  ```python
      trigger_dbt = TriggerDagRunOperator(
          task_id="trigger_dbt_transform",
          trigger_dag_id="dbt_transform",
      )
      load_candles >> trigger_dbt
  ```
- **RECEIVE ([`airflow/dags/dbt_run_dag.py:8-11`](../airflow/dags/dbt_run_dag.py#L8-L11)):**
  ```python
  with DAG(
      dag_id="dbt_transform",
      start_date=datetime(2026, 1, 1),
      schedule=None,
  ```

### Arrows `H` & `I`: `[6] daily_candles` & `[8] dbt_transform` ──`DAG state`──▶ `[7] airflow-db`

- **Route & Payload:** Airflow `LocalExecutor` ORM traffic over SQLAlchemy + `psycopg2` to internal container Postgres (`airflow-db`), storing run status, task retries, logs pointers, and triggers.
- **SEND ([`docker-compose.yml:65-67`](../docker-compose.yml#L65-L67) Airflow worker/scheduler config):**
  ```yaml
        AIRFLOW__DATABASE__SQL_ALCHEMY_CONN: postgresql+psycopg2://airflow:airflow@airflow-db/airflow
        AIRFLOW__CORE__EXECUTOR: LocalExecutor
        AIRFLOW__CORE__LOAD_EXAMPLES: "false"
  ```
- **RECEIVE ([`docker-compose.yml:36-42`](../docker-compose.yml#L36-L42) `airflow-db` database service):**
  ```yaml
    airflow-db:
      image: postgres:16
      container_name: airflow-db
      environment:
        POSTGRES_USER: airflow
        POSTGRES_PASSWORD: airflow
        POSTGRES_DB: airflow
  ```

### Arrow `J`: `[8] Airflow: dbt_transform` ──`dbt run & test`──▶ `[10] dbt Silver` *(and `[11]` / `[12]`)*

- **Route & Payload:** Airflow `BashOperator` invokes CLI `dbt run --profiles-dir .` then `dbt test --profiles-dir .` inside `/opt/airflow/dbt`, authenticating to `warehouse` via [`dbt/profiles.yml`](../dbt/profiles.yml).
- **SEND ([`airflow/dags/dbt_run_dag.py:21-29`](../airflow/dags/dbt_run_dag.py#L21-L29)):**
  ```python
      dbt_run = BashOperator(
          task_id="dbt_run",
          bash_command="cd /opt/airflow/dbt && dbt run --profiles-dir .",
      )
      dbt_test = BashOperator(
          task_id="dbt_test",
          bash_command="cd /opt/airflow/dbt && dbt test --profiles-dir .",
      )
      dbt_run >> dbt_test
  ```
- **RECEIVE ([`dbt/profiles.yml:1-12`](../dbt/profiles.yml#L1-L12)):**
  ```yaml
  crypto_lakehouse:
    target: dev
    outputs:
      dev:
        type: postgres
        host: "{{ env_var('PG_HOST', 'localhost') }}"
        port: "{{ env_var('PG_PORT', '5432') | int }}"
        user: "{{ env_var('PG_USER', 'lake') }}"
        password: "{{ env_var('PG_PASSWORD', 'lakepass') }}"
        dbname: "{{ env_var('PG_DB', 'warehouse') }}"
        schema: analytics
        threads: 4
  ```

### Arrow `K`: `[9] Postgres Bronze` ──`source views`──▶ `[10] dbt Silver`

- **Route & Payload:** In-warehouse SQL read compiled by dbt's `{{ source('raw', ...) }}` macro translating `raw` -> `public` (`raw_trades`, `raw_candles`) inside virtual `analytics.stg_*` views.
- **SEND (source declaration in [`dbt/models/staging/sources.yml:3-15`](../dbt/models/staging/sources.yml#L3-L15)):**
  ```yaml
  sources:
    - name: raw
      schema: public
      loaded_at_field: ingested_at
      tables:
        - name: raw_trades
          freshness:
            warn_after: {count: 24, period: hour}
            error_after: {count: 168, period: hour}
        - name: raw_candles
          freshness:
            warn_after: {count: 48, period: hour}
            error_after: {count: 168, period: hour}
  ```
- **RECEIVE ([`dbt/models/staging/stg_candles.sql:1-12`](../dbt/models/staging/stg_candles.sql#L1-L12) & [`dbt/models/staging/stg_trades.sql:1-2`](../dbt/models/staging/stg_trades.sql#L1-L2)):**
  ```sql
  with source as (
      select * from {{ source('raw', 'raw_candles') }}
  ),
  deduped as (
      select
          *,
          row_number() over (
              partition by product_id, cast(candle_time as date)
              order by ingested_at desc
          ) as rn
      from source
  )
  ```

### Arrow `L`: `[10] dbt Silver` ──`ref marts + post_hook`──▶ `[11] dbt Gold`

- **Route & Payload:** In-warehouse SQL dependency edges (`{{ ref('...') }}`) materializing Silver views into indexed Gold analytics tables (`dbt/dbt_project.yml:13-14`: `+materialized: table`).
- **SEND ([`dbt/models/marts/reconciliation.sql:1-8`](../dbt/models/marts/reconciliation.sql#L1-L8) & [`dbt/models/marts/dim_pair.sql:1-5`](../dbt/models/marts/dim_pair.sql#L1-L5)):**
  ```sql
  with my_daily as (
      select
          product_id,
          trade_date as day,
          sum(size)  as my_volume,
          min(price) as my_low,
          max(price) as my_high
      from {{ ref('stg_trades') }}
      group by 1, 2
  ),
  ```
- **RECEIVE ([`dbt/dbt_project.yml:9-14`](../dbt/dbt_project.yml#L9-L14) & [`dbt/models/marts/fact_trades.sql:1-7`](../dbt/models/marts/fact_trades.sql#L1-L7)):**
  ```sql
  {{
      config(
          post_hook=[
              "CREATE INDEX IF NOT EXISTS idx_fact_trades_product_time ON {{ this }} (product_id, event_time DESC)"
          ]
      )
  }}
  ```

### Arrow `M`: `[11] dbt Gold` *(+ `[10]` Silver & `[9]` Sources)* ──`schema tests`──▶ `[12] dbt Quality Gates`

- **Route & Payload:** SQL test queries compiled automatically from `schema.yml` expecting `0` failing rows (`unique`, `not_null`, `accepted_values`). Note precision detail: today the 13 assertions test `stg_trades` (`5`), `stg_candles` (`3`), and `dim_pair` (`5`), while `fact_trades`, `agg_hourly_ohlc`, `agg_daily_volume`, and `reconciliation` inherit cleaned rows upstream (`W7` in Stage 9).
- **SEND (compiled models materialized in `analytics` via [`dbt/models/marts/dim_pair.sql:6-10`](../dbt/models/marts/dim_pair.sql#L6-L10)):**
  ```sql
  select
      product_id,
      split_part(product_id, '-', 1) as base_currency,
      split_part(product_id, '-', 2) as quote_currency
  from all_pairs
  ```
- **RECEIVE ([`dbt/models/schema.yml:4-19`](../dbt/models/schema.yml#L4-L19)):**
  ```yaml
    - name: stg_trades
      columns:
        - name: trade_id
          tests:
            - unique
            - not_null
        - name: price
          tests:
            - not_null
        - name: size
          tests:
            - not_null
        - name: product_id
          tests:
            - not_null
  ```

### Arrow `N`: `[9] Postgres Bronze` ──`live raw_trades`──▶ `[13] Django`

- **Route & Payload:** Parameterized SQL `SELECT` directly reading `public.raw_trades` (bypassing Silver/Gold batch lag) so `Live Stream` and `Overview` receive sub-second trade ticks whenever `event_time` is `<= 120s` old, falling back cleanly if older or empty.
- **SEND (table rows indexed by `idx_raw_trades_product_time` created at [`ingestion/consumer.py:29-30`](../ingestion/consumer.py#L29-L30) and counted via `safe_count("public.raw_trades")`).**
- **RECEIVE ([`dashboard/lakehouse/repository.py:260-276`](../dashboard/lakehouse/repository.py#L260-L276) & [`dashboard/lakehouse/services.py:378-384`](../dashboard/lakehouse/services.py#L378-L384)):**
  ```python
  # dashboard/lakehouse/repository.py:260-275
  def get_raw_trade_points(pair: str, limit: int = 60) -> list[dict[str, Any]]:
      """Fetch most recent raw trades for a pair from public.raw_trades chronologically."""
      try:
          rows = fetch_dicts(
              """
              SELECT trade_id, side, size, price, (size * price) AS notional_value, event_time
              FROM public.raw_trades
              WHERE product_id = %s
                AND price > 0
                AND size > 0
              ORDER BY event_time DESC
              LIMIT %s
              """,
              (pair, limit),
          )
          rows.reverse()
          return rows
  ```

### Arrow `O`: `[11] dbt Gold` *(+ `[10]` `stg_candles`)* ──`analytics.* SQL & ORM`──▶ `[13] Django`

- **Route & Payload:** Two read mechanisms over PostgreSQL: (1) parameterized raw SQL in `repository.py` reading Gold marts (`dim_pair`, `fact_trades`, `agg_hourly_ohlc`, `agg_daily_volume`, `reconciliation`) plus Silver view `stg_candles`; and (2) unmanaged Django ORM (`managed = False`) backing `/admin/`.
- **SEND (dbt mart schemas compiled from [`dbt/models/marts/`](../dbt/models/marts/reconciliation.sql) & [`dbt/models/staging/stg_candles.sql`](../dbt/models/staging/stg_candles.sql)).**
- **RECEIVE — SQL Repository ([`dashboard/lakehouse/repository.py:81-94`](../dashboard/lakehouse/repository.py#L81-L94)):**
  ```python
  def get_hourly_ohlc_rows(pair: str) -> list[dict[str, Any]]:
      """Fetch raw hourly OHLC rows for a single pair."""
      try:
          return fetch_dicts(
              """
              SELECT hour, open, high, low, close, volume, trade_count
              FROM analytics.agg_hourly_ohlc
              WHERE product_id = %s
              ORDER BY hour ASC
              """,
              (pair,),
          )
      except DatabaseError:
          return []
  ```
- **RECEIVE — Unmanaged ORM ([`dashboard/lakehouse/models.py:4-17`](../dashboard/lakehouse/models.py#L4-L17)):**
  ```python
  class DimPair(models.Model):
      """Unmanaged mapping to the dbt mart analytics.dim_pair."""

      product_id = models.TextField(primary_key=True)
      base_currency = models.TextField()
      quote_currency = models.TextField()

      class Meta:
          """Django model metadata mapping to analytics.dim_pair."""

          managed = False
          db_table = '"analytics"."dim_pair"'
  ```

### Arrow `P`: `[2] Coinbase REST APIs` ──`spot ticker & FX`──▶ `[13] Django`

- **Route & Payload:** Two short-timeout (`3s`) HTTPS JSON fetches initiated on demand by Django via pooled `requests.Session` clients: (1) `/products/<pair>/ticker` when `raw_trades` is stale (`> 120s`) or `?source=coinbase`; and (2) `/v2/exchange-rates?currency=USD` cached `300s` per Gunicorn worker under `_FX_LOCK`.
- **SEND (external Coinbase HTTPS REST JSON APIs).**
- **RECEIVE — Spot Ticker ([`dashboard/lakehouse/market_feed.py:12-30`](../dashboard/lakehouse/market_feed.py#L12-L30)):**
  ```python
  def get_live_coinbase_ticker(pair: str) -> dict[str, Any] | None:
      """Fetch the current spot ticker for a pair from Coinbase Exchange."""
      try:
          resp = _TICKER_SESSION.get(
              f"https://api.exchange.coinbase.com/products/{pair}/ticker",
              timeout=3,
          )
          resp.raise_for_status()
          data = resp.json()
          return {
              "trade_id": int(data["trade_id"]) if data.get("trade_id") is not None else None,
              "price": float(data["price"]),
              "size": float(data["size"]) if data.get("size") is not None else None,
              "bid": float(data["bid"]) if data.get("bid") is not None else None,
              "ask": float(data["ask"]) if data.get("ask") is not None else None,
              "volume_24h": float(data["volume"]) if data.get("volume") is not None else None,
              "event_time": data.get("time") or datetime.now(UTC).isoformat(),
              "side": "ticker",
          }
  ```
- **RECEIVE — Thread-Safe FX Cache ([`dashboard/lakehouse/currency.py:118-136`](../dashboard/lakehouse/currency.py#L118-L136)):**
  ```python
      with _FX_LOCK:
          if (
              not force_refresh
              and _FX_CACHE["live"]
              and (now - _FX_CACHE["timestamp"] < _FX_TTL_SECONDS)
          ):
              return dict(_FX_CACHE["rates"]), True

      try:
          resp = _FX_SESSION.get(
              "https://api.coinbase.com/v2/exchange-rates?currency=USD",
              timeout=3,
          )
  ```

### Arrow `Q`: `[13] Django` ◀──`HTML & JSON /api/*`──▶ `[14] Browser UI + Chart.js`

- **Route & Payload:** Two-way HTTP/1.1 inside port `8000`: (a) Django SSR HTML (`overview`, `live`, `analytics`, `pipeline`, `/admin/`) seeding initial charts via XSS-safe `json_script`, and (b) asynchronous browser `fetch()` AJAX polling (`AbortController`) + interactive zoom/toggle JSON calls against 10 `/api/*` endpoints.
- **SEND (Browser JS — [`dashboard/lakehouse/templates/lakehouse/overview.html:193-201`](../dashboard/lakehouse/templates/lakehouse/overview.html#L193-L201)):**
  ```javascript
    async function pollOverviewLive() {
      if (ovPaused) return;
      if (ovAbort) ovAbort.abort();
      ovAbort = new AbortController();
      const url = `/api/live/?pair=${encodeURIComponent(ovPair)}&currency=${encodeURIComponent(ovCurr)}&source=auto`;
      try {
        const res = await fetch(url, { signal: ovAbort.signal });
        if (!res.ok) return;
        const data = await res.json();
  ```
- **RECEIVE (Django View — [`dashboard/lakehouse/views.py:437-451`](../dashboard/lakehouse/views.py#L437-L451)):**
  ```python
  def live_api(request):
      """Return the latest live trade/ticker snapshot and rolling stream points."""
      pair = _selected_pair(request, services.get_pairs())
      display_currency, fx_rates, _ = _resolve_display_fx(request)
      source_mode = (request.GET.get("source") or "auto").lower()
      if source_mode not in ("auto", "postgres", "coinbase"):
          source_mode = "auto"
      return JsonResponse(
          services.get_live_stream_snapshot(
              pair,
              display_currency=display_currency,
              fx_rates=fx_rates,
              source_mode=source_mode,
          )
      )
  ```

### Arrows `R` & `S`: `[6] daily_candles` & `[8] dbt_transform` ──`fail webhook POST`──▶ `[15] Observability`

- **Route & Payload:** Outbound `HTTPS POST` JSON (`{"text": "[Crypto Lakehouse] Airflow failure: ..."}`, `timeout=5`) sent automatically on any Airflow task failure when `ALERT_WEBHOOK_URL` is non-empty. Both `daily_candles` (**Arrow `R`**) and `dbt_transform` (**Arrow `S`**) share the exact same `notify_failure` callback.
- **SEND ([`airflow/dags/alerting.py:24-35`](../airflow/dags/alerting.py#L24-L35), attached at [`airflow/dags/daily_candles_dag.py:103`](../airflow/dags/daily_candles_dag.py#L103) and [`airflow/dags/dbt_run_dag.py:17`](../airflow/dags/dbt_run_dag.py#L17)):**
  ```python
  def notify_failure(context: dict) -> None:
      """Send a JSON failure notification if ALERT_WEBHOOK_URL is configured."""
      webhook_url = os.getenv("ALERT_WEBHOOK_URL", "").strip()
      if not webhook_url:
          return
      payload = build_failure_payload(context)
      try:
          response = requests.post(webhook_url, json=payload, timeout=5)
          response.raise_for_status()
      except requests.RequestException as exc:
          # Log exception type only so secret webhook URL tokens never enter Airflow logs.
          logger.warning("Failed to deliver alert webhook (%s).", type(exc).__name__)
  ```
- **RECEIVE:** External incoming webhook endpoint (`Slack` / `Discord` / `Teams` / `PagerDuty` compatible `"text"` JSON payload; no webhook consumer lives inside this repo).

### Arrow `T`: `[15] Prometheus Scraper` ──`GET /metrics/`──▶ `[13] Django`

- **Route & Payload:** Pull-based `HTTP GET /metrics/` expecting Prometheus exposition `0.0.4` plain text (`text/plain; version=0.0.4; charset=utf-8`), returning live database health, row counts, and reconciliation status gauges.
- **SEND:** External Prometheus server (or curl/browser monitoring check; [`dashboard/lakehouse/templates/lakehouse/pipeline.html:84`](../dashboard/lakehouse/templates/lakehouse/pipeline.html#L84) exposes a direct `/metrics/` quick link marked `PROM`).
- **RECEIVE ([`dashboard/lakehouse/urls.py:22`](../dashboard/lakehouse/urls.py#L22) & [`dashboard/lakehouse/views.py:454-459`](../dashboard/lakehouse/views.py#L454-L459)):**
  ```python
  def metrics_view(request):
      """Expose Prometheus-compatible warehouse and reconciliation metrics."""
      return HttpResponse(
          services.get_prometheus_metrics(),
          content_type="text/plain; version=0.0.4; charset=utf-8",
      )
  ```

---

## 4. Trace One Complete Request Across the Diagram (`Hourly OHLC` Toggle)

*(Complements Stage 2's `1W` daily-candle trace by tracing a toggle straight into a Gold `post_hook`-indexed mart table!)*

Suppose you are viewing **`Analytics & OHLC`** ([`assets/screens/03-analytics-ohlc.png`](assets/screens/03-analytics-ohlc.png)) for `BTC-USD` in `USD` and click the **`Hourly OHLC`** button. Result after reload-free update: [`assets/screens/07-analytics-hourly-toggle.png`](assets/screens/07-analytics-hourly-toggle.png).

1. **`[Box 14] Browser UI + Chart.js` ([`dashboard/lakehouse/templates/lakehouse/analytics.html:274-281`](../dashboard/lakehouse/templates/lakehouse/analytics.html#L274-L281)):**
   - The `#hourlyToggleBtn` click handler flips `useHourly = true`, swaps button class to `btn-dark`, relabels text to `"Showing: Hourly OHLC"`, and calls `refreshCandlesCard(days)`.
2. **`[Box 14]` ──`Arrow Q`──▶ `[Box 13]` ([`dashboard/lakehouse/templates/lakehouse/analytics.html:243-247`](../dashboard/lakehouse/templates/lakehouse/analytics.html#L243-L247)):**
   - `refreshCandlesCard()` sees `useHourly === true` and fires an asynchronous `fetch("/api/ohlc/?pair=BTC-USD&currency=USD")` **without** submitting the global GET form or reloading the comparison/volume charts.
3. **`[Box 13] Django URL + View Parsing` ([`dashboard/lakehouse/urls.py:16`](../dashboard/lakehouse/urls.py#L16) & [`dashboard/lakehouse/views.py:361-373`](../dashboard/lakehouse/views.py#L361-L373)):**
   - `dashboard/lakehouse/urls.py:16` routes `"api/ohlc/"` -> `views.ohlc_api(request)`.
   - `views.ohlc_api` validates `"BTC-USD"` (`_selected_pair`) and checks `_resolve_display_fx(request)` (`currency="USD"` -> triggers **`[Box 2]` ──`Arrow P`──▶ `[Box 13]`** only if the 300s `_FX_CACHE` expired).
4. **`[Box 13]` ──`Arrow O`──▶ `[Box 11] Gold Mart (analytics.agg_hourly_ohlc)` ([`dashboard/lakehouse/services.py:89-98`](../dashboard/lakehouse/services.py#L89-L98) & [`dashboard/lakehouse/repository.py:81-94`](../dashboard/lakehouse/repository.py#L81-L94)):**
   - `services.get_hourly_ohlc("BTC-USD", ...)` calls `repository.get_hourly_ohlc_rows("BTC-USD")`.
   - PostgreSQL executes `SELECT hour, open, high, low, close, volume, trade_count FROM analytics.agg_hourly_ohlc WHERE product_id = %s ORDER BY hour ASC`, accelerated by the dbt `post_hook` B-tree index `idx_agg_hourly_ohlc_product_hour (product_id, hour DESC)` ([`dbt/models/marts/agg_hourly_ohlc.sql:4`](../dbt/models/marts/agg_hourly_ohlc.sql#L4)).
5. **`[Box 13] Django Service & Response` ──`Arrow Q`──▶ `[Box 14]` ([`dashboard/lakehouse/services.py:73-86`](../dashboard/lakehouse/services.py#L73-L86) & [`dashboard/lakehouse/views.py:365-372`](../dashboard/lakehouse/views.py#L365-L372)):**
   - `_convert_ohlc_rows` converts `hour` to ISO-8601 (`_serialize_iso`) and converts `open`/`high`/`low`/`close` if viewing a cross-currency (`(amount / from_rate) * to_rate`), returning HTTP `200 OK` JSON `{"pair": "BTC-USD", "display_currency": "USD", "ohlc": [...]}`.
6. **`[Box 14] Browser Canvas Redraw + URL Sync` ([`dashboard/lakehouse/templates/lakehouse/analytics.html:224-259`](../dashboard/lakehouse/templates/lakehouse/analytics.html#L224-L259) & [`dashboard/lakehouse/templates/lakehouse/analytics.html:213-222`](../dashboard/lakehouse/templates/lakehouse/analytics.html#L213-L222)):**
   - `applyCandleSeries(toSeries(rows, true))` updates y-bounds with `8%` wick headroom, animates `candleChart` + `candleVolChart`, `wickPlugin` repaints every high-low wick, heading changes to `BTC-USD Hourly OHLC (USD)`, and `window.history.replaceState` stamps `?hourly=1` onto the URL bar cleanly.

---

## 5. How the Architecture Evolved (`commit 30d5c3e` -> `4a966ee`)

### Before vs. Now

![Original Nov 25 README ASCII Diagram](assets/diagrams/00-old-readme-architecture.png)

> **Simple Explanation (Explain Like I'm 10):** Think of this early `8`-box drawing as the very first rough map drawn on Day 1 (`commit 30d5c3e`). It shows trades coming in at the top and daily candles below, **but notice two bugs**: the orange `daily` arrow points backwards toward Coinbase (as if Airflow sent candles out instead of downloading them), and half the real project—the second `dbt_transform` robot, `airflow-db`, live shortcuts, failure bells, and Prometheus gauges—isn't even drawn yet!

**Detailed Explanation (Step-by-Step):**
1. **Top Streaming Line (`Coinbase WebSocket -> producer.py -> Kafka -> consumer.py -> PostgreSQL`):** Correctly shows live market ticks flowing through Python workers and Kafka (`trades.raw`) into Bronze landing tables (`public.raw_*`), though it omitted `WS_MODE`, `SequenceTracker`, `SIGTERM` flushing, and `BATCH_COMMIT_SIZE`.
2. **Dashed Orange Left Arrow (`Airflow DAG -> Coinbase REST /candles`, marked `daily`):** Historical directional error in commit `30d5c3e`—visually implied Airflow pushed data left toward Coinbase instead of pulling `/candles` inward into `raw_candles`.
3. **Bottom Transformation & Serving Stack (`PostgreSQL -> dbt -> Django`):** Showed `staging` views feeding `marts` tables and `dbt tests`, then Django reading gold tables, **while completely omitting** `dbt_transform` chaining (`Arrow G`), `airflow-db` (`Box 7`), sub-second `public.raw_trades` live reads (`Arrow N`), Coinbase Spot/FX REST fetches (`Arrow P`), Gunicorn/WhiteNoise serving (`Box 13`), failure webhook alerts (`Box 15`), and `/metrics/` scraping (`Arrow T`).

### Verified Commit Timeline (`git diff --shortstat 30d5c3e HEAD`: `61 files changed, +4,955 insertions, -34 deletions`)

| Phase & Commit(s) | Date | What Changed in Codebase `[From commits/docs]` | Architecture Evolution Effect (`[From commits/docs]` / `[Inferred]`) |
|---|---|---|---|
| **1. Skeleton (`30d5c3e`)** | `2026-11-25` | Created `README.md:9-25`, `CORRECTIONS.md:1-141`, `.env.example`, `requirements.txt`, `quality/expectations/.gitkeep` | `[From commits/docs]` Established ELT design & documented early Streamlit/SQLAlchemy/Coinbase fixes (`CORRECTIONS.md`) before Python modules existed. |
| **2. Core Pipeline (`7080525`, `1067f63`)** | `2026-11-25` | Built `ingestion/` (`producer.py`, `consumer.py`, `db.py`), `docker-compose.yml`, `daily_candles_dag.py`, `dbt/` staging + marts + `schema.yml` | `[From commits/docs]` Implemented Boxes `3–6, 7, 9–12` end to end: KRaft Kafka -> Postgres Bronze -> SQL Silver/Gold + 13 dbt quality gates. |
| **3. Web App & FX (`bb1ea68`, `a3e48b5`, `10dfc3d`, `f087e26`, `0dd9b0d`)** | `2026-11-25..27` | Replaced Streamlit notes (`CORRECTIONS.md`) with Django (`dashboard/`), GitHub Actions CI (`ci.yml`), 9 multi-quote pairs (`USD/EUR/GBP`), live FX pivot, and live `/api/live/` polling | `[From commits/docs]` Added CI, multi-currency analytics, and `Arrow N` (`raw_trades` live reads) + `Arrow P` (FX/Spot fallback) `[Inferred]`: added direct raw reads so the UI never appears frozen between batch runs (`Q-Author 3`). |
| **4. SOLID & UI Redesign (`26cb2e9`, `d589e3c`)** | `2026-12-02` | Split monolithic Django view/service logic into `repository.py` / `services.py` / `currency.py` / `market_feed.py`, eliminated N+1 queries with `ROW_NUMBER()`, added 4 tabs + custom `wickPlugin` + `USER_GUIDE.md` | `[From commits/docs]` Clean separation of concerns + batch SQL queries + reload-free Chart.js UX without adding a Node.js bundler (`Q-Author 14`). |
| **5. Production Hardening & Docs (`d59257a`, `d670f9a`, `4a966ee`)** | `2026-12-02` | Added `airflow/Dockerfile` (`dbt-postgres`), `dbt_run_dag.py`, `alerting.py`, dbt `post_hook` indexes, `sources.yml` freshness, `SequenceTracker` mutex + `SIGTERM`, `dashboard/Dockerfile` (`Gunicorn` + `WhiteNoise`), `--profile web`/`docker-postgres`, `/metrics/`, `pyproject.toml`, `is_paused_upon_creation=False`, and fixed CI `isort`/test scope | `[From commits/docs]` Transformed a local dev prototype into containerized, observable infrastructure (`Boxes 8, 13, 15` & `Arrows G, J, R, S, T`). `[Inferred]`: Compose profiles kept Postgres/web optional so local host Postgres + `.venv` stay zero-friction (`Q-Author 1, 16`). |

> Notice: `README.md:9-25` never got updated after `30d5c3e`—so the old ASCII diagram missed 49+ architectural additions (`dbt_transform`, `airflow-db`, `Arrows N/P/R/S/T`, Gunicorn/WhiteNoise, Prometheus `/metrics/`, and Chart.js 4-tab AJAX). Part E below provides the ready-to-apply replacement!

---

## 6. 6-Box Compressed Whiteboard Version & 60-Second Spoken Pitch

Use this **6-box skeleton** (`Boxes 1–15` grouped into 6 logical blocks) for fast whiteboard recall while keeping the full numbering ready if probed deeper:

![6-Box Whiteboard Architecture View](assets/diagrams/whiteboard-6box.png)

> **Simple Explanation (Explain Like I'm 10):** Instead of trying to draw all `15` boxes under interview pressure, fold them into these `6` big Lego blocks you can sketch in 60 seconds: live coin ticks fly across the **top green stream belt (`3–5 -> 9–12`)**, daily candles + dbt triggers run through the **middle scheduler (`6–8`)**, cleaned metrics feed the **bottom Django & Chart.js storefront (`13–14`)** (using `<= 120s` Bronze `Arrow N` or `Spot REST Arrow P` for live ticks), and **Observability (`15`)** handles failure alerts and Prometheus `/metrics/`.

**Detailed Explanation (Step-by-Step):**
1. **Ingestion Cluster (`Boxes 1–2 -> 3–5 & 6–8`):** Left-most Coinbase card splits live `matches` WebSocket (`Arrow A`) into `Kafka Stream Path (3–5: producer -> trades.raw -> consumer, SequenceTracker, acks=all, batched commits)` and daily `REST /candles` (`Arrow E`) into `Airflow Batch + dbt DAGs (6–8: daily_candles -> TriggerDagRunOperator -> dbt_transform)`.
2. **Warehouse & ELT Cluster (`Boxes 9–12 -> Postgres + dbt ELT`):** Absorbs streaming raw trades (`Arrow D`) and daily candles (`Arrow F`), deduplicates via Silver views (`stg_* ROW_NUMBER`), materializes indexed Gold marts + `reconciliation` (`OK / DIVERGENT / NO_STREAM_DATA`), and runs `13 schema.yml` + SLA tests (`Arrow J`).
3. **Serving & Observability Cluster (`Boxes 13–14 & 15`):** `Django + Gunicorn + Chart.js UI` reads Gold/Silver marts (`Arrow O`) for analytics, Bronze (`Arrow N`, `<= 120s`) or Coinbase Spot (`Arrow P`, `+ 300s FX cache`) for live cards, and exposes `4` tabs, `10` JSON APIs, `/admin/`, `/api/health/` (`200/503`), and `/metrics/` (`Arrow T`) while Airflow callbacks send failure JSON webhooks (`Arrows R, S`).

### 60-Second Spoken Architecture Pitch *(Practice Aloud)*

> *"This is a hybrid streaming-and-batch crypto lakehouse ingesting public Coinbase market feeds into PostgreSQL for multi-currency analytics.*
> *On the streaming path (`Boxes 1–5`), a Python WebSocket producer tracks monotonic per-pair sequence numbers under a thread lock, publishes `match` events to a single-node KRaft Kafka topic (`trades.raw`) with `acks=all`, and a batching consumer loads them append-only into `public.raw_trades` (`Box 9`). On the batch path (`Boxes 6–8`), an unpaused `@daily` Airflow DAG fetches official daily OHLCV bars from Coinbase REST via `execute_values` into `raw_candles` and triggers `dbt_transform` to materialize Silver deduplicated views (`Box 10` via `ROW_NUMBER()`), indexed Gold marts (`Box 11` via `post_hook`, including `reconciliation` auditing stream completeness), and 13 schema/freshness gates (`Box 12`), firing sanitized JSON failure webhooks if either DAG breaks (`Box 15`).*
> *Finally, a layered Django + Gunicorn/WhiteNoise service (`Box 13`) reads Bronze directly for sub-second live ticks (`Arrow N`, failing over to Coinbase Spot after 120 seconds over `Arrow P`), reads Gold/Silver for Chart.js analytics (`Arrow O -> Q`), and exports zero-dependency Prometheus gauges on `/metrics/` (`Arrow T`)."*

---

## 7. 10 Approved-Diagram Interview Questions (`Q109`–`Q118`)

*(Also indexed in Category 10 of [`stage-08-interview-qa.md`](stage-08-interview-qa.md#category-10-approved-architecture-diagram-probes-q109q118).)*

### `Q109` · *Junior* — Trace one live WebSocket trade (`Box 1`) from Coinbase all the way onto `/live/` (`Box 14`).

- **Spoken Answer:** Coinbase pushes a `"match"` JSON frame over `wss://` (`Arrow A`) into `ingestion/producer.py` (`Box 3`), which validates sequence continuity (`SequenceTracker`), logs gaps, and calls `producer.send("trades.raw", data)` (`Arrow B`) into KRaft Kafka (`Box 4`). `ingestion/consumer.py` (`Box 5`) polls under group `trade-loader` (`Arrow C`), type-casts via `parse_trade_record`, and inserts (`Arrow D`) into `public.raw_trades` (`Box 9`) every `BATCH_COMMIT_SIZE` messages. Within seconds, `/live/` (`Box 14`) polls `GET /api/live/` (`Arrow Q`), and Django (`Box 13`) reads those newest Bronze rows directly via `Arrow N` (`<= 120s` fresh), converting to the chosen display currency (`Arrow P` FX rate cache) before Chart.js updates in place.
- **Code Anchor:** [`ingestion/producer.py:80-109`](../ingestion/producer.py#L80-L109), [`ingestion/consumer.py:47-93`](../ingestion/consumer.py#L47-L93), [`dashboard/lakehouse/repository.py:260-276`](../dashboard/lakehouse/repository.py#L260-L276), [`dashboard/lakehouse/services.py:378-395`](../dashboard/lakehouse/services.py#L378-L395).
- **Likely Follow-Up:** *Does that live trade appear in `fact_trades` on `/admin/` immediately too?* -> **Hint:** No! `fact_trades` (`Box 11`) updates only when Airflow `dbt_transform` (`Box 8`) runs `dbt run` (`Arrow J`).

### `Q110` · *Mid* — Point to the two arrows coming OUT of `Box 9` (`Postgres Bronze`) and explain why both exist.

- **Spoken Answer:** `Arrow K` feeds `dbt` Silver views (`Box 10`) for SQL deduplication, type cleansing, and Gold mart builds (`Box 11`) on batch schedules. `Arrow N` lets Django (`Box 13`) read `public.raw_trades` directly for `get_live_stream_snapshot()` (`dashboard/lakehouse/services.py:378`). Both exist intentionally (`[Inferred]`, `Q-Author 3`): batch `dbt run` cannot power sub-second live tickers between daily triggers, yet reading Bronze directly is an intentional trade-off because un-deduplicated Bronze ticks could briefly include rare at-least-once duplicates (`W6`).
- **Code Anchor:** [`dbt/models/staging/stg_trades.sql:1-23`](../dbt/models/staging/stg_trades.sql#L1-L23), [`dashboard/lakehouse/repository.py:260-276`](../dashboard/lakehouse/repository.py#L260-L276), [`dashboard/lakehouse/services.py:378-384`](../dashboard/lakehouse/services.py#L378-L384).
- **Likely Follow-Up:** *How do you keep Bronze reads (`Arrow N`) fast as `raw_trades` grows past millions of rows?* -> **Hint:** Composite descending index `idx_raw_trades_product_time (product_id, event_time DESC)` created at [`ingestion/consumer.py:29-30`](../ingestion/consumer.py#L29-L30) lets `LIMIT 60` scan only the top 60 entries per pair.

### `Q111` · *Mid* — Explain every connection leaving or entering `Box 2` (`Coinbase REST APIs`).

- **Spoken Answer:** `Box 2` serves two completely distinct paths across `Arrow E` and `Arrow P`: (1) **`Arrow E` -> `Box 6` (`daily_candles`)** calls `products/{pair}/candles?granularity=86400` daily (`timeout=30`) to populate authoritative exchange candles in Bronze `raw_candles`; (2) **`Arrow P` -> `Box 13` (`Django`)** serves both live spot fallbacks (`/products/{pair}/ticker`, `timeout=3`) when Postgres has no fresh trades (`> 120s`) and USD FX conversion rates (`/v2/exchange-rates?currency=USD`, cached `300s` under `_FX_LOCK`).
- **Code Anchor:** [`airflow/dags/daily_candles_dag.py:58-67`](../airflow/dags/daily_candles_dag.py#L58-L67), [`dashboard/lakehouse/market_feed.py:12-32`](../dashboard/lakehouse/market_feed.py#L12-L32), [`dashboard/lakehouse/currency.py:115-144`](../dashboard/lakehouse/currency.py#L115-L144).
- **Likely Follow-Up:** *What bug existed in the original Nov 25 `README.md` diagram regarding `Arrow E`?* -> **Hint:** The old ASCII drew `◀─daily─`, wrongly suggesting Airflow pushed data *into* Coinbase; data actually flows Coinbase REST -> Airflow (`Arrow E`).

### `Q112` · *Mid* — If Kafka (`Box 4`) crashes for 2 minutes while `producer.py` (`Box 3`) runs, what happens?

- **Spoken Answer:** `producer.py` (`create_producer()`) retries transient broker failures up to `PRODUCER_RETRIES` (`5`, [`ingestion/settings.py:32`](../ingestion/settings.py#L32)) under `acks=all`, and logs send failures rather than halting the WebSocket thread silently. However (`W4`), `producer.send(topic, data)` (`ingestion/producer.py:107`) is asynchronous without an `.add_errback(...)` or local dead-letter file spill—if Kafka stays unreachable longer than `kafka-python` retries/buffer timeouts, queued trades drop and WebSocket `SequenceTracker` will log gaps on reconnect (`Q102`). Once Kafka restarts, `consumer.py` (`Box 5`) automatically resumes polling group `trade-loader` cleanly from its last committed offset.
- **Code Anchor:** [`ingestion/producer.py:58-66, 107`](../ingestion/producer.py#L58-L107), [`ingestion/settings.py:31-32`](../ingestion/settings.py#L31-L32), [`ingestion/consumer.py:60-68`](../ingestion/consumer.py#L60-L68).
- **Likely Follow-Up:** *How would you harden that border between `Box 3` and `Box 4` in production?* -> **Hint:** Attach asynchronous `Future` `.add_errback()` metrics/alerts plus a local JSONL fallback ring buffer, and deploy multi-broker Kafka (`RF=3, min.insync.replicas=2`).

### `Q113` · *Mid* — Why is there a separate `Box 7` (`airflow-db`) instead of storing Airflow metadata in `Box 9` (`warehouse`)?

- **Spoken Answer:** Mixing Airflow's scheduler tables (`dag_run`, `task_instance`, `xcom`) into the analytics warehouse clutters schemas, forces shared DB user privileges across orchestration internals and BI readers, and prevents cleanly resetting orchestration state (`airflow db migrate` / `airflow_db_data` volume) without risking market data (`[Inferred]`). Isolating `airflow-db` as its own `postgres:16` service (`docker-compose.yml:36-49`) also enables `LocalExecutor` parallelism (`docker-compose.yml:66`) rather than Airflow's default single-threaded SQLite DB.
- **Code Anchor:** [`docker-compose.yml:36-49, 57-67`](../docker-compose.yml#L36-L67).
- **Likely Follow-Up:** *Notice `docker-compose.yml` uses `AIRFLOW_PG_HOST` / `host.docker.internal` for `warehouse` but `@airflow-db` for metadata—why?* -> **Hint:** Metadata always stays inside the Compose network (`@airflow-db`), whereas local host Postgres runs on port `5432` outside Docker (`host.docker.internal`), avoiding port conflicts unless `--profile docker-postgres` is enabled.

### `Q114` · *Senior* — Compare what happens inside `Box 10` (`Silver`) vs `Box 11` (`Gold`) vs `Box 12` (`Quality Gates`) during `Arrow J`.

- **Spoken Answer:** `Arrow J` triggers `dbt_run >> dbt_test` (`airflow/dags/dbt_run_dag.py:29`). First, `dbt run` compiles `Box 10` (`stg_trades`, `stg_candles`) as PostgreSQL **views** (`+materialized: view`, `dbt/dbt_project.yml:11-12`) deduplicating Bronze via `ROW_NUMBER()` (`ASC` on `trade_id`, `DESC` on daily candle `ingested_at`). Next, `Arrow L` materializes `Box 11` (`dim_pair`, `fact_trades`, `agg_hourly_ohlc`, `agg_daily_volume`, `reconciliation`) as physical **tables** (`+materialized: table`), firing `post_hook` `CREATE INDEX IF NOT EXISTS` statements (`dbt/models/marts/fact_trades.sql:4`, `dbt/models/marts/agg_hourly_ohlc.sql:4`) right after build. Finally, `dbt test` runs 13 assertions (`Box 12`, `dbt/models/schema.yml:1-46`) over `stg_trades`, `stg_candles`, and `dim_pair` (`Arrow M`), triggering `notify_failure` (`Arrow S`) if any assertion returns `> 0` failing rows.
- **Code Anchor:** [`airflow/dags/dbt_run_dag.py:21-29`](../airflow/dags/dbt_run_dag.py#L21-L29), [`dbt/dbt_project.yml:9-14`](../dbt/dbt_project.yml#L9-L14), [`dbt/models/marts/agg_hourly_ohlc.sql:1-7`](../dbt/models/marts/agg_hourly_ohlc.sql#L1-L7), [`dbt/models/schema.yml:1-46`](../dbt/models/schema.yml#L1-L46).
- **Likely Follow-Up:** *Look closely at `Arrow J -> Box 10 -> Box 11 -> Box 12`: what happens if `dbt test` fails after `dbt run` finished?* -> **Hint:** Bad Gold rows remain live in `analytics.*` until fixed (`W13` lack of Write-Audit-Publish staging schema swap).

### `Q115` · *Mid* — Which arrow queries Bronze, which queries Silver, and which queries Gold inside `Box 13` (`Django`)?

- **Spoken Answer:** `Arrow N` queries **Bronze `public.raw_trades`** directly (`repository.get_raw_trade_points`) for 60 sub-second live stream ticks; `Arrow O` queries **both Silver and Gold**: it queries Silver view **`analytics.stg_candles`** (`get_candle_rows`, `get_multi_pair_candle_rows`, `get_overview_aggregates`) for daily historical OHLCV candles and 14d/30d normalized returns, and queries **Gold marts** (`analytics.dim_pair`, `analytics.fact_trades`, `analytics.agg_hourly_ohlc`, `analytics.agg_daily_volume`, `analytics.reconciliation`) for pair filters, `/admin/` ORM views (`DimPair`, `FactTrade`), hourly OHLC, volumes, and QA reconciliation. *(Knowing Silver `stg_candles` is queried directly distinguishes someone who actually read `dashboard/lakehouse/repository.py:144` from someone guessing from an abstract medallion diagram!)*
- **Code Anchor:** [`dashboard/lakehouse/repository.py:138-339`](../dashboard/lakehouse/repository.py#L138-L339), [`dashboard/lakehouse/models.py:14-45`](../dashboard/lakehouse/models.py#L14-L45).
- **Likely Follow-Up:** *Should Django be querying Silver `stg_candles` directly instead of a Gold `fact_daily_candles` table?* -> **Hint:** Ideally promote daily candles into a Gold `fact_daily_candles` table (indexed on `(product_id, day DESC)`) so BI/API queries hit only Gold and avoid runtime window sorts across Bronze `raw_candles`.

### `Q116` · *Mid* — Walk through how `Arrows R`, `S`, and `T` (`Box 15`) keep operations visibility without heavy APM infrastructure.

- **Spoken Answer:** Instead of adding Celery/Sentry/Prometheus client libraries into containers, observability stays lightweight and zero-extra-dependency: `Arrows R` & `S` attach `notify_failure` (`airflow/dags/alerting.py:24-35`) to both Airflow DAGs, posting Slack/Discord-compatible `{"text": ...}` webhooks (`timeout=5`) on failure while scrubbing exceptions down to `type(exc).__name__` so secret tokens never hit Airflow logs. Meanwhile `Arrow T` exposes `GET /metrics/` (`views.metrics_view` -> `services.get_prometheus_metrics`, `dashboard/lakehouse/services.py:398-432`) rendering 6 Prometheus `0.0.4` gauges (`lakehouse_db_up`, Bronze/Gold counts, `lakehouse_reconciliation_ok_ratio`, and status breakdown labels) directly with stdlib Python string formatting.
- **Code Anchor:** [`airflow/dags/alerting.py:9-35`](../airflow/dags/alerting.py#L9-L35), [`dashboard/lakehouse/services.py:398-432`](../dashboard/lakehouse/services.py#L398-L432), [`dashboard/lakehouse/views.py:454-459`](../dashboard/lakehouse/views.py#L454-L459).
- **Likely Follow-Up:** *What risk does unauthenticated `GET /metrics/` carry if exposed on the public internet (`W1`)?* -> **Hint:** Internal warehouse volume counts (`raw_trades_total`, `reconciliation_total`) leak freely until protected by internal VPC routing, bearer auth, or reverse-proxy IP allowlisting.

### `Q117` · *Senior* — If Coinbase WebSocket (`Box 1`) stops streaming permanently, what stays green vs turns degraded across `Boxes 9–15`?

- **Spoken Answer:** The batch path stays **green**: `Box 6` (`daily_candles`) keeps pulling official daily candles via `Arrow E`, updating Bronze `raw_candles` (`Box 9`) and Silver `stg_candles` (`Box 10`) so Overview 14d sparklines and Analytics 350d candlesticks keep rendering cleanly. Live tabs (`Box 14`) stay green too: once `raw_trades` (`Arrow N`) ages past `120s`, `services.get_live_stream_snapshot` seamlessly fails over via `Arrow P` to `"coinbase_ticker"` spot prices (`dashboard/lakehouse/services.py:328-346`). Meanwhile on the warehouse side, `/metrics/` (`Arrow T`) drops `lakehouse_reconciliation_ok_ratio` toward `0.0` (`NO_STREAM_DATA` / `DIVERGENT` in `reconciliation.sql`), and after `24h` (`warn_after`) / `168h` (`error_after`), `dbt source freshness` (`dbt/models/staging/sources.yml:8-11`) flags `raw_trades` as stale (if run in `dbt_run_dag.py` — `W7`).
- **Code Anchor:** [`dashboard/lakehouse/services.py:328-346, 378-384`](../dashboard/lakehouse/services.py#L328-L384), [`dbt/models/marts/reconciliation.sql:26-35`](../dbt/models/marts/reconciliation.sql#L26-L35), [`dbt/models/staging/sources.yml:8-11`](../dbt/models/staging/sources.yml#L8-L11).
- **Likely Follow-Up:** *What happens if **both** PostgreSQL (`Box 9/11`) goes down AND the user visits `/live/` (`Box 14`)?* -> **Hint:** `/api/health/` returns HTTP `503` (`dashboard/lakehouse/views.py:316`), SSR templates display the Postgres alert banner (`dashboard/lakehouse/templates/lakehouse/base.html:340-345`), yet `/api/live/` still fetches live `"coinbase_ticker"` pricing over `Arrow P` while reporting `raw_trades_total: None`!

### `Q118` · *Senior* — Which parts of `Boxes 1–15` are tested in CI (`.github/workflows/ci.yml`), and what diagram arrows does CI intentionally bypass?

- **Spoken Answer:** CI (`lint-and-test`, `.github/workflows/ci.yml:10-26`) installs `requirements.txt` and runs: (1) `ruff check ingestion airflow dashboard` across `Boxes 3, 5, 6, 8, 13, 15`; (2) 6 `ingestion` `unittest` cases validating `parse_pairs`, `SequenceTracker`, `handle_trade_message`, and `parse_trade_record`; and (3) 10 Django `SimpleTestCase` tests (`DJANGO_DB_ENGINE=sqlite`, `dashboard/config/settings.py:65-71`) mocking `repository` SQL queries and Coinbase REST responses (`dashboard/lakehouse/tests.py:1-422`) to verify `currency`, `alerting`, `/metrics/`, `/api/health/` `503`/`200`, and 4-tab views. Intentionally bypassed (`W15`, `Q-Author 15`): zero live Kafka (`Arrows B, C`), zero real Postgres SQL (`Arrows D, F, K, L, M, N, O`), zero `dbt run`/`dbt test` (`Arrow J`), and zero headless JS Chart.js DOM execution (`Arrow Q` client side).
- **Code Anchor:** [`.github/workflows/ci.yml:1-26`](../.github/workflows/ci.yml#L1-L26), [`ingestion/tests.py:1-100`](../ingestion/tests.py#L1-L100), [`dashboard/lakehouse/tests.py:1-422`](../dashboard/lakehouse/tests.py#L1-L422).
- **Likely Follow-Up:** *How would you expand CI coverage cleanly without blowing up PR wait times?* -> **Hint:** Add a `postgres:16` GitHub Actions service container job on `main` (or nightly) executing `dbt run && dbt test` + real `repository.py` SQL tests against ephemeral seeded Bronze rows (`Stage 9`, Days 4–10 roadmap).

---

## 8. Part E — Historical vs. Updated Root `README.md` Architecture Diagram

> **Applied Update Note:** Following review and approval, root [`README.md:7-11`](../README.md#L7-L11) has been updated from the initial commit `30d5c3e` sketch to the rendered full-pipeline architecture diagram [`02-architecture-components.png`](assets/diagrams/02-architecture-components.png) (`dbt_transform` DAG, fixed inbound Coinbase REST candle pull arrow, `airflow-db`, `post_hook` indexes + freshness, direct Bronze `Arrow N`, live FX/Spot `Arrow P`, Gunicorn/WhiteNoise + Chart.js UI, webhook failure alerts, and `/metrics/`).

### Historical Diagram (`commit 30d5c3e`, `2026-11-25`)

![Historical Nov 25 README Architecture Diagram](assets/diagrams/00-old-readme-architecture.png)

> **Simple Explanation (Explain Like I'm 10):** Think of this early `8`-box drawing as the very first rough map drawn on Day 1 (`commit 30d5c3e`). It shows trades coming in at the top and daily candles below, **but notice two bugs**: the orange `daily` arrow points backwards toward Coinbase (as if Airflow sent candles out instead of downloading them), and half the real project—the second `dbt_transform` robot, `airflow-db`, live shortcuts, failure bells, and Prometheus gauges—isn't even drawn yet!

**Detailed Explanation (Step-by-Step):**
1. **Top Streaming Line (`Coinbase WebSocket -> producer.py -> Kafka -> consumer.py -> PostgreSQL`):** Correctly shows live market ticks flowing through Python workers and Kafka (`trades.raw`) into Bronze landing tables (`public.raw_*`), though it omitted `WS_MODE`, `SequenceTracker`, `SIGTERM` flushing, and `BATCH_COMMIT_SIZE`.
2. **Dashed Orange Left Arrow (`Airflow DAG -> Coinbase REST /candles`, marked `daily`):** Historical directional error in commit `30d5c3e`—visually implied Airflow pushed data left toward Coinbase instead of pulling `/candles` inward into `raw_candles`.
3. **Bottom Transformation & Serving Stack (`PostgreSQL -> dbt -> Django`):** Showed `staging` views feeding `marts` tables and `dbt tests`, then Django reading gold tables, **while completely omitting** `dbt_transform` chaining (`Arrow G`), `airflow-db` (`Box 7`), sub-second `public.raw_trades` live reads (`Arrow N`), Coinbase Spot/FX REST fetches (`Arrow P`), Gunicorn/WhiteNoise serving (`Box 13`), failure webhook alerts (`Box 15`), and `/metrics/` scraping (`Arrow T`).

### Updated Diagram Applied to [`README.md:7-11`](../README.md#L7-L11)

![Updated Full-Pipeline Architecture Diagram](assets/diagrams/02-architecture-components.png)

> **Simple Explanation (Explain Like I'm 10):** Read this blueprint from **top to bottom like a five-story factory**. **Floor 1 (top)** is Coinbase outside the building sending live trades (`1`) and daily price books (`2`). **Floor 2** splits the work into two teams: a **green non-stop conveyor belt (`3–5`)** catching live ticks every second, and an **Airflow scheduler office (`6–8`)** collecting nightly snapshots and triggering our cleaner robot. **Floor 3 (blue)** is the PostgreSQL storage vault (`9`) feeding Silver clean views (`10`), Gold summary tables (`11`), and `13` data quality inspectors (`12`). **Floor 4 (bottom)** is our Django storefront (`13`) painting interactive charts (`14`), ringing failure alarms, and sharing vitals with Prometheus (`15`).

**Detailed Explanation (Step-by-Step):**
1. **Zone 1 — External Sources (`Boxes 1–2`):** `Box 1` (`wss://ws-feed.exchange.coinbase.com`, `ingestion/settings.py:27`) streams continuous trades (`Arrow A`), while `Box 2` provides `/candles`, `/ticker`, and `/v2/exchange-rates` (`Arrows E, P`).
2. **Zone 2a — Streaming Lane (`Boxes 3–5`):** `ingestion/producer.py:1-204` (`Box 3`) tracks per-pair sequence gaps with a thread lock and publishes to Kafka (`apache/kafka:3.8.0` KRaft `:9092`, `Box 4`, `Arrow B` with `acks=all`). `ingestion/consumer.py:1-105` (`Box 5`, group `trade-loader`) polls batches (`Arrow C`) and executes SQL `INSERT` batches (`Arrow D`).
3. **Zone 2b — Batch Orchestration (`Boxes 6–8`):** `daily_candles` (`Box 6`, `airflow/dags/daily_candles_dag.py:1-115`) runs `@daily`, unpacks Coinbase arrays, loads `raw_candles` via `execute_values` (`Arrow F`), triggers `dbt_transform` (`Box 8`, `airflow/dags/dbt_run_dag.py:1-29`, `Arrow G`), and both persist scheduler metadata inside `airflow-db` (`Box 7`, `Arrows H, I`).
4. **Zone 3 — Warehouse Medallion & Quality (`Boxes 9–12`):** Raw append-only Bronze tables (`Box 9`) feed Silver deduplication views (`Box 10`: `stg_trades` `ROW_NUMBER` ASC, `stg_candles` DESC, `Arrow K`), indexed Gold marts (`Box 11`: `dim_pair`, `fact_trades`, `agg_hourly_ohlc`, `agg_daily_volume`, `reconciliation`, `Arrow L`), and `13` schema/freshness gates (`Box 12`, `Arrow M`, `dbt/models/schema.yml:1-46`) triggered by `dbt run >> dbt test` (`Arrow J`).
5. **Zone 4 — Web Serving & Observability (`Boxes 13–15`):** `Django + Gunicorn + WhiteNoise` (`Box 13`, `:8000`) queries Bronze (`Arrow N`, `<= 120s` live), Gold/Silver (`Arrow O`), and Coinbase Spot/FX (`Arrow P`) to power 4 Chart.js tabs + JSON APIs + read-only `/admin/` (`Box 14`, `Arrow Q`). Failures post JSON webhooks (`Arrows R, S`, `Box 15`), and Prometheus polls `/metrics/` (`Arrow T`).

*Key upgrades from the historical sketch to the verified `15`-box / `20`-arrow diagram in [`README.md:7-11`](../README.md#L7-L11):*
1. **Corrected Arrow `E` direction:** Coinbase REST `/candles` flows **inbound** to Airflow (`[2] -> [6]`), rather than Airflow pointing outward to Coinbase.
2. **Explicit orchestration & metadata:** Splits `daily_candles` (`6`) triggering `dbt_transform` (`8`) via `TriggerDagRunOperator` (`Arrow G`), both backed by `airflow-db` (`7`, Arrows `H`/`I`).
3. **Complete serving bypasses:** Documents direct Bronze queries (`Arrow N`, `<=120s` live reads) and Coinbase Spot/FX REST fetches (`Arrow P`), plus bidirectional UI/JSON (`Arrow Q`).
4. **Production observability:** Adds Airflow failure webhooks (`[15]`, Arrows `R`/`S`) and Prometheus `/metrics/` scraping (`Arrow T`).

*Paired with the Diagram Numbering Key in [`README.md:11`](../README.md#L11):*

> **Diagram Numbering Key:** Boxes `1`–`15` and Arrows `A`–`T` correspond 1-to-1 with the visual architecture and code walkthrough in [`11-architecture-diagram-explained.md`](11-architecture-diagram-explained.md).

---

## 9. New Terms Introduced in Stage 11 (Synced to Stage 10 Glossary)

`DAG Chaining (TriggerDagRunOperator)`, `Lineage Edge (source() / ref())`, `Liveness vs. Readiness Fallback`.

---

**STAGE 11 COMPLETE:** All chapters (`0`–`11`), diagrams (`20` Mermaid `.mmd` sources + `23` rendered `.png` diagrams including historical & whiteboard visuals), screenshots (`7`), Q&As (`118`), honest weaknesses (`16`), root [`README.md`](../README.md) architecture update, and the compiled PDF are complete and verified.
