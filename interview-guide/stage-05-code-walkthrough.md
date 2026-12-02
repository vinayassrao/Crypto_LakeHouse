# Stage 5: Core Code Walkthrough (14 Essential Files)

> **How to use this chapter:** Every code block below is copied verbatim from the repository. Read the **Role**, **Why It Exists**, **Line-by-Line Walkthrough**, **"Where to Point in an Interview"**, and **Self-Test Checkpoint** for each of the **14 core files**. Every component links back to the approved **Stage 1.5** boxes (`1`–`15`) and arrows (`A`–`T`).

## Map of the 14 Core Files

| # | File Path | Lines | Architecture Box / Arrow | Core Responsibility |
|---:|---|---:|---|---|
| 1 | `ingestion/settings.py` | 33 | Boxes `3`, `5` | Parses env vars (`CRYPTO_PAIRS`, `WS_MODE`, Kafka topic/durability, consumer batch size). |
| 2 | `ingestion/producer.py` | 204 | Box `3` (Arrows `A`, `B`) | Streams live Coinbase `matches` WebSocket frames, detects sequence gaps, publishes JSON to Kafka. |
| 3 | `ingestion/consumer.py` | 105 | Box `5` (Arrows `C`, `D` -> `9`) | Reads Kafka topic `trades.raw`, creates Bronze `raw_trades` + index, commits Postgres batches. |
| 4 | `airflow/dags/daily_candles_dag.py` | 115 | Box `6` (Arrows `E`, `F`, `G`, `H`, `R`) | Fetches daily Coinbase REST OHLCV candles, batch-inserts `raw_candles`, triggers `dbt_transform`. |
| 5 | `airflow/dags/dbt_run_dag.py` | 29 | Box `8` (Arrows `I`, `J`, `S`) | Runs `dbt run >> dbt test` inside the Airflow container after candle ingestion finishes. |
| 6 | `airflow/dags/alerting.py` | 35 | Arrows `R`, `S` -> Box `15` | Builds and sends webhook failure JSON while hiding secret URLs from Airflow logs. |
| 7 | `dbt/models/staging/stg_trades.sql` | 23 | Box `10` (Arrow `K`) | Silver view deduplicating `public.raw_trades` via `ROW_NUMBER()` and removing invalid prices/sizes. |
| 8 | `dbt/models/marts/agg_hourly_ohlc.sql` | 21 | Box `11` (Arrow `L`) | Gold OHLC hourly rollup using Postgres `array_agg(...)[1]` plus `post_hook` index creation. |
| 9 | `dbt/models/marts/reconciliation.sql` | 35 | Box `11` (Arrow `L`) | Gold cross-source QA audit comparing streamed daily volume against official Coinbase candles. |
| 10 | `dashboard/config/settings.py` | 110 | Box `13` | Configures Django middleware (WhiteNoise), Postgres vs SQLite CI switch, UTC, and TLS cookie flags. |
| 11 | `dashboard/lakehouse/currency.py` | 144 | Box `13` (Arrow `P`) | Parses pairs, caches live Coinbase USD exchange rates for 300s, and converts currencies via USD pivot. |
| 12 | `dashboard/lakehouse/repository.py` | 339 | Box `13` (Arrows `N`, `O`) | Holds `ALLOWED_COUNT_TABLES` allowlist and every parameterized PostgreSQL query for Django. |
| 13 | `dashboard/lakehouse/services.py` | 432 | Box `13` (Arrows `N`, `O`, `P`, `T`) | Formats live stream snapshots (120s freshness fallback to Coinbase spot), FX conversion, and `/metrics/`. |
| 14 | `dashboard/lakehouse/views.py` | 459 | Box `13` (Arrows `Q`, `T`) | Validates URL query parameters and serves 4 HTML views, 10 JSON APIs, and Prometheus `/metrics/`. |

---

## Part A: Streaming Ingestion Layer (Files 1–3 · Boxes `3`–`5`, `9`, Arrows `A`–`D`)

### File 1: `ingestion/settings.py` (`ingestion/settings.py:1-33`)

- **Role:** Shared configuration module imported by both `ingestion/producer.py` (Box `3`) and `ingestion/consumer.py` (Box `5`).
- **Why it exists:** Prevents duplicate `.env` loading and ensures producer/consumer agree on Kafka topic name, broker address, and valid uppercase trading pairs `[Inferred from shared imports in producer.py:12 and consumer.py:10]`.

```python
# ingestion/settings.py:1-33
import os
from pathlib import Path

from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parent.parent / ".env")

DEFAULT_PAIRS_CSV = (
    "BTC-USD,ETH-USD,SOL-USD,"
    "BTC-EUR,ETH-EUR,BTC-GBP,"
    "XRP-USD,ADA-USD,DOGE-USD"
)


def parse_pairs(raw: str | None = None) -> list[str]:
    """Parse a comma-separated list of Coinbase product IDs."""
    source = raw if raw is not None else os.getenv("CRYPTO_PAIRS", DEFAULT_PAIRS_CSV)
    seen: list[str] = []
    for item in source.split(","):
        cleaned = item.strip().upper()
        if cleaned and cleaned not in seen:
            seen.append(cleaned)
    return seen


PAIRS = parse_pairs()
WS_URL = os.getenv("COINBASE_WS_URL", "wss://ws-feed.exchange.coinbase.com")
WS_MODE = os.getenv("WS_MODE", "single").strip().lower()
TOPIC = os.getenv("KAFKA_TOPIC_TRADES", "trades.raw")
BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
PRODUCER_ACKS = os.getenv("PRODUCER_ACKS", "all")
PRODUCER_RETRIES = max(0, int(os.getenv("PRODUCER_RETRIES", "5")))
BATCH_COMMIT_SIZE = max(1, int(os.getenv("CONSUMER_BATCH_SIZE", "1")))
```

- **Line-by-line notes:**
  - `:6`: `Path(__file__).resolve().parent.parent / ".env"` locates the repository root `.env` file even if someone launches Python from inside `ingestion/` rather than repo root.
  - `:8-12`: Tracks 9 crypto pairs across `USD`, `EUR`, and `GBP` quotes. Notice `dashboard/lakehouse/currency.py:10-14` repeats this exact CSV fallback so ingestion and Django can deploy cleanly in isolation `[Inferred from independent Docker contexts]`.
  - `:15-23`: `parse_pairs` strips whitespace, uppercases tokens, skips empty entries (like trailing commas), and preserves insertion order while removing duplicates (`if cleaned and cleaned not in seen`). Returning `raw` optionally also lets unit tests call `parse_pairs("...")` without mutating process env vars.
  - `:28-33`: Normalizes `WS_MODE` (`"single"` vs `"per_pair"`), sets Kafka topic `"trades.raw"` and durability `"all"` (`acks=all` waits for all in-sync broker replicas), and clamps `PRODUCER_RETRIES >= 0` and `BATCH_COMMIT_SIZE >= 1` so negative/zero env values cannot break loops.
- **Point an interviewer here:** Open `ingestion/settings.py:28-33` to show how durability (`PRODUCER_ACKS`), latency vs throughput (`BATCH_COMMIT_SIZE`), and WebSocket topology (`WS_MODE`) are tuned entirely via environment variables without changing code.

---

### File 2: `ingestion/producer.py` (`ingestion/producer.py:1-204`)

- **Role:** Implements **Box `3`**, consuming Coinbase WebSocket trade frames (**Arrow `A`**) and producing durable JSON events to Kafka (**Arrow `B`** -> **Box `4`**).
- **Why it exists:** Isolates flaky external WebSocket networking from PostgreSQL writes and logs out-of-order/dropped Coinbase sequence gaps in real time `[From commits/docs: producer.py:30, producer.py:92-105]`.

#### Block 2.1 — Imports, Sys Path Setup, and Logging (`ingestion/producer.py:1-26`)

```python
# ingestion/producer.py:1-26
import json
import logging
import signal
import sys
import threading
from pathlib import Path

import websocket
from kafka import KafkaProducer

sys.path.append(str(Path(__file__).resolve().parent))
from settings import (
    BOOTSTRAP_SERVERS,
    PAIRS,
    PRODUCER_ACKS,
    PRODUCER_RETRIES,
    TOPIC,
    WS_MODE,
    WS_URL,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)
```
- `:11-12`: Appending the `ingestion/` directory to `sys.path` lets both `python ingestion/producer.py` (CLI script run) and `python -m unittest` (test runner) import `settings` without requiring an editable `pip install -e .` `[Inferred from usage in producer.py and consumer.py]`.

#### Block 2.2 — Thread-Safe `SequenceTracker` (`ingestion/producer.py:29-46`)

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
- `:34-35`: Stores the highest `sequence` seen per trading pair protected by a `threading.Lock()`, because `WS_MODE=per_pair` spawns up to 9 concurrent worker threads sharing one `SequenceTracker` instance.
- `:39-46`: If Coinbase delivers `seq = 100` after `seq = 99`, `seq - prev - 1` returns `0` (normal). If `seq = 103` arrives next, it returns `3` (warning: 3 frames missed — e.g., reconnect gap). If an older replay `seq = 98` arrives, it keeps the max (`103`) and returns `< 0` (`out-of-order/duplicate`).
- `:43`: Taking `max(prev, seq)` guarantees a stale replay never moves the high-water mark backward. Note: on the Coinbase `matches` channel sharing multi-channel exchange sequences, sequence gaps can occur between non-match exchange events, so this logs warnings rather than halting `[Inferred]`.

#### Block 2.3 — Socket Grouping, Producer Factory & Subscribe JSON (`ingestion/producer.py:49-77`)

```python
# ingestion/producer.py:49-77
def build_pair_groups(pairs: list[str], mode: str = "single") -> list[list[str]]:
    """Split pairs into one shared socket group or one dedicated socket per pair."""
    if not pairs:
        return []
    if mode == "per_pair":
        return [[pair] for pair in pairs]
    return [list(pairs)]


def create_producer() -> KafkaProducer:
    """Create a KafkaProducer serialized as UTF-8 JSON with configured durability."""
    acks: str | int = int(PRODUCER_ACKS) if PRODUCER_ACKS.isdigit() else PRODUCER_ACKS
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        acks=acks,
        retries=PRODUCER_RETRIES,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    )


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
- `:49-55`: Lets operators choose one shared WebSocket for all pairs (`WS_MODE=single`, low overhead) vs isolated per-pair sockets (`WS_MODE=per_pair`) so one dropped/slow pair socket doesn't disrupt other feeds.
- `:60`: Converts numeric strings like `"1"` or `"0"` into `int` (which `kafka-python` expects) while preserving `"all"` verbatim as a string!
- `:65`: Automatically JSON-serializes and UTF-8 encodes every Python `dict` passed to `producer.send()`.
- `:69-77`: Subscribes specifically to Coinbase's `"matches"` channel (actual executed trades, not noisy order-book `"l2update"` churn).

#### Block 2.4 — Frame Filtering & Kafka Publish (`ingestion/producer.py:80-109`)

```python
# ingestion/producer.py:80-109
def handle_trade_message(
    raw_message: str,
    producer: KafkaProducer,
    tracker: SequenceTracker,
    topic: str = TOPIC,
) -> bool:
    """Parse a WebSocket frame and publish match events to Kafka."""
    data = json.loads(raw_message)
    if data.get("type") != "match":
        return False

    product_id = data["product_id"]
    gap = tracker.observe(product_id, data.get("sequence"))
    if gap < 0:
        logger.warning(
            "Out-of-order/duplicate sequence for %s (seq=%s)",
            product_id,
            data.get("sequence"),
        )
    elif gap > 0:
        logger.warning(
            "Sequence gap of %s for %s (seq=%s)",
            gap,
            product_id,
            data.get("sequence"),
        )

    producer.send(topic, data)
    logger.info("Published %s @ %s (size=%s)", product_id, data["price"], data["size"])
    return True
```
- `:87-89`: Immediately drops Coinbase control messages (`"subscriptions"`, `"heartbeat"`) without failing; only `"match"` events proceed to Kafka.
- `:107`: Calls asynchronous `producer.send(topic, data)` so WebSocket callback processing stays fast (note: `producer.send()` buffers internally; `main()` calls `producer.flush()` on exit at `:199`).

#### Block 2.5 — Reconnecting Worker Loop & Graceful Shutdown (`ingestion/producer.py:112-204`)

```python
# ingestion/producer.py:112-204
def run_worker(
    pair_group: list[str],
    producer: KafkaProducer,
    tracker: SequenceTracker,
    stop_event: threading.Event,
    active_sockets: list[websocket.WebSocketApp] | None = None,
) -> None:
    """Run a reconnecting WebSocket loop for a pair group until stop_event is set."""

    def on_open(ws):
        """Subscribe to Coinbase matches channel once the socket opens."""
        logger.info("WebSocket connected, subscribing to pairs: %s", pair_group)
        ws.send(build_subscribe_payload(pair_group))

    def on_message(ws, message):
        """Process each incoming WebSocket trade frame safely."""
        if stop_event.is_set():
            ws.close()
            return
        try:
            handle_trade_message(message, producer, tracker)
        except (json.JSONDecodeError, KeyError, TypeError) as exc:
            logger.warning("Skipping malformed WS frame: %s", exc)

    def on_error(ws, error):
        """Log WebSocket transport errors without terminating the reconnect loop."""
        logger.error("WebSocket error (%s): %s", pair_group, error)

    while not stop_event.is_set():
        ws = websocket.WebSocketApp(
            WS_URL,
            on_open=on_open,
            on_message=on_message,
            on_error=on_error,
        )
        if active_sockets is not None:
            active_sockets.append(ws)
        try:
            ws.run_forever(ping_interval=20, ping_timeout=10)
        finally:
            if active_sockets is not None and ws in active_sockets:
                active_sockets.remove(ws)
        if stop_event.is_set():
            break
        logger.warning("WebSocket closed (%s), reconnecting in 5s...", pair_group)
        stop_event.wait(5)


def main() -> None:
    """Run the Coinbase WebSocket-to-Kafka trade producer in single or per-pair mode."""
    producer = create_producer()
    tracker = SequenceTracker()
    stop_event = threading.Event()
    active_sockets: list[websocket.WebSocketApp] = []
    groups = build_pair_groups(PAIRS, mode=WS_MODE)
    logger.info("Starting producer in WS_MODE=%s (%s worker(s)).", WS_MODE, len(groups))

    def _request_shutdown(signum, _frame):
        """Signal all WebSocket worker threads to terminate cleanly."""
        logger.info("Received signal %s, shutting down producer...", signum)
        stop_event.set()

    signal.signal(signal.SIGINT, _request_shutdown)
    signal.signal(signal.SIGTERM, _request_shutdown)

    threads = [
        threading.Thread(
            target=run_worker,
            args=(group, producer, tracker, stop_event, active_sockets),
            daemon=True,
        )
        for group in groups
    ]
    for thread in threads:
        thread.start()

    try:
        while not stop_event.is_set():
            stop_event.wait(1)
    except KeyboardInterrupt:
        stop_event.set()
    finally:
        # Close quiet sockets proactively so worker threads do not block until the next ping/frame.
        for ws in active_sockets.copy():
            ws.close()
        for thread in threads:
            thread.join(timeout=3)
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
```
- `:140-157`: Uses keep-alive heartbeats (`ping_interval=20`, `ping_timeout=10`) inside `run_forever` so dead half-open TCP sockets are detected within 30s and automatically retried after `stop_event.wait(5)`.
- `:157` vs `time.sleep(5)`: Waiting on `stop_event.wait(5)` wakes up immediately when `Ctrl+C` (`SIGINT`) or Docker stop (`SIGTERM`) fires instead of hanging 5 seconds!
- `:194-200`: Look closely at the comment (`:194`, `[From commits/docs]`): closing `active_sockets.copy()` wakes threads blocked inside `ws.run_forever()` on quiet pairs (like `BTC-GBP`), joins up to 3s, and calls `producer.flush()` + `producer.close()` so buffered in-memory trades are delivered to Kafka before process exit.
- **Point an interviewer here:** Open `ingestion/producer.py:194-200` for graceful shutdown, and `ingestion/producer.py:37-46` for lock-safe sequence gap detection.

---

### File 3: `ingestion/consumer.py` (`ingestion/consumer.py:1-105`)

- **Role:** Implements **Box `5`**, pulling messages from Kafka (**Arrow `C`**) and loading rows into PostgreSQL Bronze `public.raw_trades` (**Arrow `D`** -> **Box `9`**).
- **Why it exists:** Decouples fast WebSocket capture from database availability (Kafka retains events during Postgres maintenance) and isolates table DDL + type casting cleanly from downstream SQL `[Inferred from Kafka buffer architecture]`.

```python
# ingestion/consumer.py:1-105
import json
import logging
import sys
from pathlib import Path

from kafka import KafkaConsumer

sys.path.append(str(Path(__file__).resolve().parent))
from db import get_conn
from settings import BATCH_COMMIT_SIZE, BOOTSTRAP_SERVERS, TOPIC

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)

CREATE_RAW_TRADES_SQL = """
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
"""

INSERT_RAW_TRADE_SQL = """
    INSERT INTO raw_trades (
        trade_id, sequence, product_id, side, size, price, event_time
    ) VALUES (%s, %s, %s, %s, %s, %s, %s)
"""


def ensure_raw_trades_table(conn) -> None:
    """Create raw_trades table and lookup index if they do not exist."""
    with conn.cursor() as cur:
        cur.execute(CREATE_RAW_TRADES_SQL)
    conn.commit()


def parse_trade_record(payload: dict) -> tuple:
    """Validate and coerce an incoming Kafka trade message into a SQL parameter tuple."""
    return (
        int(payload["trade_id"]),
        int(payload["sequence"]),
        str(payload["product_id"]),
        str(payload["side"]),
        float(payload["size"]),
        float(payload["price"]),
        payload["time"],
    )


def create_consumer() -> KafkaConsumer:
    """Create a KafkaConsumer reading JSON trade messages from the trades topic."""
    return KafkaConsumer(
        TOPIC,
        bootstrap_servers=BOOTSTRAP_SERVERS,
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="earliest",
        group_id="trade-loader",
    )


def main() -> None:
    """Consume trades from Kafka and persist them into PostgreSQL raw_trades."""
    conn = get_conn()
    ensure_raw_trades_table(conn)
    logger.info("Table raw_trades ready (batch_size=%s).", BATCH_COMMIT_SIZE)

    consumer = create_consumer()
    logger.info("Listening for trades on topic %s...", TOPIC)
    pending = 0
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


if __name__ == "__main__":
    main()
```

- **Line-by-line highlights:**
  - `:18-31`: **Idempotent Bronze schema (`raw_trades`):** Uses `CREATE TABLE IF NOT EXISTS` (no `UNIQUE` constraint on `trade_id` intentionally so Kafka redelivery/replay inserts fast and `stg_trades.sql` deduplicates downstream — see Stage 9 critique). Also creates the composite B-tree index `idx_raw_trades_product_time ON raw_trades (product_id, event_time DESC)` (`:29-30`) so Django's `/api/live/` `ORDER BY event_time DESC LIMIT 60` (`dashboard/lakehouse/repository.py:266-272`) stays fast as the table grows!
  - `:47-57`: Explicit Python type coercion (`int`, `str`, `float`) catches corrupt messages in Python (`KeyError`, `TypeError`, `ValueError` caught at `:85-87`) rather than aborting Postgres transactions (`poison pill` protection). Notice `payload["time"]` is passed to PostgreSQL `TIMESTAMPTZ`.
  - `:60-68`: `group_id="trade-loader"` tracks consumer offsets inside Kafka `__consumer_offsets`, and `auto_offset_reset="earliest"` ensures a fresh consumer group reads backlogged events from offset 0.
  - `:89-99`: Inserts row-by-row inside one open cursor and commits Postgres whenever `pending >= BATCH_COMMIT_SIZE` (defaults to `1` for immediate live dashboard visibility `[Inferred]` — see `ingestion/settings.py:33`, tunable upward for bulk throughput), plus flushes any uncommitted tail batch in `finally:` (`:98-99`). Notice `consumer` relies on `kafka-python` default `enable_auto_commit=True` *(examined in Stage 6 & Stage 9)*.
- **Point an interviewer here:** Open `ingestion/consumer.py:29-30` (`idx_raw_trades_product_time`) and `:84-99` (poison-pill validation + batched commit + tail flush).

### Self-Test Checkpoint A (Streaming Ingestion)

1. **Why does `SequenceTracker.observe` (`ingestion/producer.py:43`) use `max(prev, seq)` instead of `prev = seq`?**
   - *Answer:* If an out-of-order replay frame arrives with a lower sequence number (`gap < 0`), unconditionally overwriting `prev` would drag the watermark backward and falsely flag the next normal frame as sequential or skewed.
2. **What happens in `ingestion/consumer.py` if one Kafka message is missing `"price"`?**
   - *Answer:* `parse_trade_record(msg.value)` (`:47-57`) raises `KeyError`, `:85-87` logs `"Skipping malformed Kafka trade payload"`, and `continue` moves cleanly to the next Kafka message without crashing the consumer loop.
3. **Why does `stop_event.wait(5)` beat `time.sleep(5)` inside `ingestion/producer.py:157`?**
   - *Answer:* When `SIGINT`/`SIGTERM` calls `stop_event.set()`, any sleeping reconnect worker wakes up immediately instead of blocking container teardown for up to 5 seconds.

---

## Part B: Batch Orchestration & Failure Alerting (Files 4–6 · Boxes `6`, `8`, `15`, Arrows `E`–`J`, `R`–`S`)

### File 4: `airflow/dags/daily_candles_dag.py` (`airflow/dags/daily_candles_dag.py:1-115`)

- **Role:** Implements **Box `6`**, querying official 24-hour candles from Coinbase REST (**Arrow `E`** -> **Box `2`**), loading Bronze `public.raw_candles` (**Arrow `F`** -> **Box `9`**), and triggering `dbt_transform` (**Arrow `G`** -> **Box `8`**).
- **Why it exists:** WebSocket trade ticks miss offline periods and past months; daily Coinbase candles give the dashboard 350 days of historical charts AND an official ground-truth volume baseline for QA reconciliation `[From commits/docs: README.md:15-23, reconciliation.sql:1-35]`.

#### Block 4.1 — Imports, Config, DDL & Connection (`airflow/dags/daily_candles_dag.py:1-56`)

```python
# airflow/dags/daily_candles_dag.py:1-55
import os
import time
from datetime import datetime, timedelta

import psycopg2
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from psycopg2.extras import execute_values

from alerting import notify_failure

DEFAULT_PAIRS = (
    "BTC-USD,ETH-USD,SOL-USD,"
    "BTC-EUR,ETH-EUR,BTC-GBP,"
    "XRP-USD,ADA-USD,DOGE-USD"
)
PAIRS = [
    p.strip().upper()
    for p in os.getenv("CRYPTO_PAIRS", DEFAULT_PAIRS).split(",")
    if p.strip()
]

CREATE_RAW_CANDLES_SQL = """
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
"""

INSERT_CANDLES_TEMPLATE = """
    INSERT INTO raw_candles (
        product_id, candle_time, low, high, open, close, volume
    ) VALUES %s
"""


def get_conn():
    """Connect to the warehouse Postgres (defaults to container host 'warehouse')."""
    return psycopg2.connect(
        host=os.getenv("PG_HOST", "warehouse"),
        port=os.getenv("PG_PORT", "5432"),
        dbname=os.getenv("PG_DB", "warehouse"),
        user=os.getenv("PG_USER", "lake"),
        password=os.getenv("PG_PASSWORD", "lakepass"),
    )
```
- `:50`: Notice the default `PG_HOST` is `"warehouse"` (Docker service name), whereas inside `docker-compose.yml:68` for host Postgres setups `AIRFLOW_PG_HOST` defaults to `host.docker.internal` so the Airflow container reaches Windows/macOS host Postgres (`:5432`).

#### Block 4.2 — Coinbase Candle Array Unpacking & Batch Insert (`airflow/dags/daily_candles_dag.py:58-91`)

```python
# airflow/dags/daily_candles_dag.py:58-91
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


def fetch_and_load(**context):
    """Ensure raw_candles exists and batch-insert daily candles for all configured pairs."""
    conn = get_conn()
    try:
        with conn.cursor() as cur, requests.Session() as session:
            cur.execute(CREATE_RAW_CANDLES_SQL)
            conn.commit()

            for pair in PAIRS:
                records = fetch_pair_candles(session, pair)
                if records:
                    execute_values(
                        cur,
                        INSERT_CANDLES_TEMPLATE,
                        records,
                        template="(%s, to_timestamp(%s), %s, %s, %s, %s, %s)",
                    )
                    conn.commit()
                print(f"Loaded {len(records)} candles for {pair}")
                time.sleep(1)
    finally:
        conn.close()
```
- `:60`: `granularity=86400` asks Coinbase Exchange for `86,400`-second (24-hour) OHLCV buckets (`max ~300–350` rows returned per request).
- `:66`: **Critical API column order:** Coinbase returns `[ts, low, high, open, close, volume]` — **NOT** standard `OHLC` (`[open, high, low, close]`)! Matching that order at `:66` avoids silently swapping `open` and `low` `[From commits/docs: CORRECTIONS.md note verified against airflow/dags/daily_candles_dag.py:59, airflow/dags/daily_candles_dag.py:66]`.
- `:74`: Reuses one `requests.Session()` HTTP connection across all 9 pairs and ensures `conn.close()` runs in `finally:`.
- `:81-87`: `psycopg2.extras.execute_values` expands hundreds of tuples into a single multi-row `INSERT INTO raw_candles (...) VALUES (...), (...), ...`, converting Unix epoch seconds with SQL `to_timestamp(%s)` (`TIMESTAMPTZ`), committing cleanly per pair so partial progress isn't lost if pair #8 fails.
- `:89`: `time.sleep(1)` enforces polite rate limiting between Coinbase REST requests `[Inferred]`.

#### Block 4.3 — Airflow DAG Graph (`airflow/dags/daily_candles_dag.py:94-115`)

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
- `:98-99`: `catchup=False` prevents Airflow from launching dozens of historical backfill runs between `2026-01-01` and today upon first boot; `is_paused_upon_creation=False` enables the DAG automatically without manual UI unpausing `[Inferred]`.
- `:100-104`: Attaches 2 retries (5 minutes apart) and failure webhook callback `notify_failure` (**Arrow `R`**).
- `:111-115`: Runs `fetch_and_load_candles` first, then triggers `dbt_transform` downstream (**Arrow `G`**) only after raw candles load succeeds.
- **Point an interviewer here:** Open `airflow/dags/daily_candles_dag.py:66` (Coinbase `[ts, low, high, open, close, volume]` order) and `:81-86` (`execute_values` + `to_timestamp`).

---

### File 5: `airflow/dags/dbt_run_dag.py` (`airflow/dags/dbt_run_dag.py:1-29`)

- **Role:** Implements **Box `8`**, executing `dbt run` then `dbt test` against PostgreSQL (**Arrow `J`** -> **Boxes `10`–`12`**).
- **Why it exists:** Separates transformation from ingestion so operators can manually re-run dbt transformations (`dbt_transform`) independently from Coinbase extraction `[Inferred from schedule=None and TriggerDagRunOperator split]`.

```python
# airflow/dags/dbt_run_dag.py:1-29
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

from alerting import notify_failure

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

- **Line-by-line highlights:**
  - `:11`: `schedule=None` means it has no standalone cron; it runs purely when triggered by `daily_candles` (`airflow/dags/daily_candles_dag.py:111-114`) or manually in Airflow UI/CLI. Notice therefore intraday `raw_trades` do not reach Silver/Gold tables until either `daily_candles` finishes or an operator triggers `dbt_transform`.
  - `:23,27`: `--profiles-dir .` tells dbt to read `/opt/airflow/dbt/profiles.yml` instead of looking in `~/.dbt/`, matching the Docker volume mount `docker-compose.yml:77`.
  - `:29`: `dbt_test` (`Box 12`) executes **only if** `dbt_run` succeeds cleanly.
- **Point an interviewer here:** Open `airflow/dags/dbt_run_dag.py:11`, `airflow/dags/dbt_run_dag.py:21-29` (`schedule=None` + `dbt run >> dbt test`).

---

### File 6: `airflow/dags/alerting.py` (`airflow/dags/alerting.py:1-35`)

- **Role:** Implements failure alert delivery along **Arrows `R` & `S`** -> **Box `15`** (`ALERT_WEBHOOK_URL`).
- **Why it exists:** Sends Slack/Discord-compatible webhook alerts on DAG task failures when `ALERT_WEBHOOK_URL` is configured, while preventing webhook secret token leakage in Airflow logs `[From commits/docs: alerting.py:25,34]`.

```python
# airflow/dags/alerting.py:1-35
import logging
import os

import requests

logger = logging.getLogger(__name__)


def build_failure_payload(context: dict) -> dict:
    """Build a webhook-compatible failure alert payload from an Airflow context."""
    ti = context.get("task_instance")
    dag_id = getattr(ti, "dag_id", "unknown_dag")
    task_id = getattr(ti, "task_id", "unknown_task")
    run_id = context.get("run_id", "unknown_run")
    exc = context.get("exception")
    return {
        "text": (
            f"[Crypto Lakehouse] Airflow failure: "
            f"dag={dag_id} task={task_id} run={run_id} error={exc}"
        )
    }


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

- **Line-by-line highlights:**
  - `:11-15`: Safely extracts `dag_id`, `task_id`, `run_id`, and `exception` via `.get()` and `getattr(..., "unknown_*")` so missing Airflow mock objects never crash the callback itself.
  - `:17`: Uses `"text"` top-level key matching standard Slack/webhook incoming JSON webhooks `[Inferred]`.
  - `:26-28`: Optional activation — if `ALERT_WEBHOOK_URL` is blank/unset, returns silently without failing local development runs.
  - `:31`: Uses `timeout=5` so a slow/unreachable webhook server cannot hang an Airflow worker slot.
  - `:34-35`: **Security gem:** Requests exceptions (`ConnectionError`, `HTTPError`) often embed the full target URL (including secret tokens like `/webhooks/<id>/<secret>`) inside `str(exc)`. Logging ONLY `type(exc).__name__` deliberately keeps webhook secrets out of Airflow logs `[From commits/docs: alerting.py:34]`.
- **Point an interviewer here:** Open `airflow/dags/alerting.py:33-35` — interviewers love seeing intentional secret sanitization in exception handlers!

### Self-Test Checkpoint B (Batch Airflow & Alerting)

1. **Why is unpacking Coinbase's `/candles` response as `(ts, open_, high, low, close, volume)` a subtle bug?**
   - *Answer:* Coinbase Exchange returns `[time, low, high, open, close, volume]`, not OHLC order; `airflow/dags/daily_candles_dag.py:66` unpacks `ts, low, high, open_, close, volume` specifically to map each element cleanly.
2. **Why does `airflow/dags/alerting.py:35` log `type(exc).__name__` instead of `exc`?**
   - *Answer:* `requests` exception strings frequently contain the destination URL (`ALERT_WEBHOOK_URL`), which embeds secret webhook tokens; logging only the class name protects secrets in Airflow logs (`airflow/dags/alerting.py:34`).
3. **Why is `dbt_run_dag.py` configured with `schedule=None`?**
   - *Answer:* Instead of guessing when candle extraction finishes on an independent cron, `airflow/dags/daily_candles_dag.py:111-114` triggers `dbt_transform` directly upon completion via `TriggerDagRunOperator`.

---

## Part C: Warehouse ELT & Quality Layer (Files 7–9 · Boxes `10`–`12`, Arrows `K`–`M`)

Under `dbt/dbt_project.yml:9-14`, every model in `staging/` materializes as a SQL **view** (`+materialized: view` -> **Box `10`**) so zero storage is duplicated, while every model in `marts/` materializes as a physical PostgreSQL **table** (`+materialized: table` -> **Box `11`**) for fast dashboard queries `[From commits/docs: dbt/dbt_project.yml:11-14]`. All 13 schema checks (`unique`, `not_null`, `accepted_values`) live in `dbt/models/schema.yml:1-46` (**Box `12`**).

### File 7: `dbt/models/staging/stg_trades.sql` (`dbt/models/staging/stg_trades.sql:1-23`)

- **Role:** Implements Silver deduplication view **Box `10`**, reading Bronze `public.raw_trades` (**Arrow `K`** -> **Box `9`**).
- **Why it exists:** Kafka delivers **at-least-once**; if the consumer restarts or replays offsets, identical `trade_id` records land twice in `public.raw_trades` (because `ingestion/consumer.py:19-28` intentionally omits `UNIQUE (trade_id)`). `stg_trades.sql` eliminates duplicates cleanly in SQL before any downstream mart aggregates money or volume `[From commits/docs: CORRECTIONS.md at-least-once talking points]`.

```sql
-- dbt/models/staging/stg_trades.sql:1-23
with source as (
    select * from {{ source('raw', 'raw_trades') }}
),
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

- **Line-by-line notes:**
  - `:2`: `{{ source('raw', 'raw_trades') }}` resolves via `dbt/models/staging/sources.yml:4-11` to `public.raw_trades` and builds dbt's lineage DAG edge `Box 9 -> Box 10`.
  - `:7-9`: Assigns `rn = 1, 2, 3...` within every `trade_id` bucket ordered chronologically by earliest `ingested_at`. Keeping only `rn = 1` keeps the first arrived row cleanly `[From commits/docs]`.
  - `:19`: Extracts calendar UTC `trade_date` once in Silver so Gold models (`reconciliation.sql`, `agg_daily_volume.sql`, `fact_trades.sql`) do not repeat `cast(event_time as date)`.
  - `:21-23`: Filters out duplicates (`rn = 1`) AND invalid zero/negative price or size rows (`price > 0 and size > 0`) before `dbt_test` (`Box 12`) runs `unique` and `not_null` tests (`dbt/models/schema.yml:4-18`).
- **Point an interviewer here:** Open `dbt/models/staging/stg_trades.sql:7-9`, `dbt/models/staging/stg_trades.sql:21` to explain how you reconcile at-least-once Kafka ingestion with deterministic Silver uniqueness.

---

### File 8: `dbt/models/marts/agg_hourly_ohlc.sql` (`dbt/models/marts/agg_hourly_ohlc.sql:1-21`)

- **Role:** Implements Gold hourly candlestick aggregation table **Box `11`** via `{{ ref('stg_trades') }}` (**Arrow `L`** -> `analytics.agg_hourly_ohlc`).
- **Why it exists:** Turns raw tick trades into OHLCV bars (`open`, `high`, `low`, `close`, `volume`, `trade_count`) to power the `Hourly OHLC` button on Analytics & OHLC and live fallback pricing on Overview `[From commits/docs: agg_hourly_ohlc.sql:9-10]`.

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

- **Line-by-line notes:**
  - `:1-7`: Because `dbt run` recreates `+materialized: table` models on each run, a bare SQL `CREATE INDEX` run manually once would vanish next run. `post_hook` tells dbt to recreate `idx_agg_hourly_ohlc_product_hour` on `(product_id, hour DESC)` automatically right after building `{{ this }}`! Notice `dashboard/lakehouse/repository.py:84-90` (`WHERE product_id = %s ORDER BY hour ASC`) and `dashboard/lakehouse/repository.py:303-308` (`DISTINCT ON (product_id) ... ORDER BY product_id, hour DESC`) both benefit directly `[Inferred from index columns vs query predicates]`.
  - `:9-10,14,17`: PostgreSQL lacks native `FIRST(price)`/`LAST(price)` aggregate functions (like DuckDB or TimescaleDB). Putting `order by event_time asc` inside `array_agg(...)` builds an array sorted chronologically and `[1]` (1-indexed in Postgres!) plucks the **open** price; reversing to `order by event_time desc` plucks the **close** price cleanly in one table scan (`group by 1, 2`) without expensive window subqueries!
- **Point an interviewer here:** Open `dbt/models/marts/agg_hourly_ohlc.sql:3-5`, `dbt/models/marts/agg_hourly_ohlc.sql:14`, `dbt/models/marts/agg_hourly_ohlc.sql:17` to show both PostgreSQL-idiomatic SQL (`array_agg(...)[1]`) and production query performance thinking (`post_hook` indexes).

---

### File 9: `dbt/models/marts/reconciliation.sql` (`dbt/models/marts/reconciliation.sql:1-35`)

- **Role:** Implements Gold cross-source data quality audit table **Box `11`** (`analytics.reconciliation`) joining streaming trades (`stg_trades`) with batch official candles (`stg_candles`).
- **Why it exists:** Verifies streaming capture completeness automatically by catching gaps where Coinbase's official 24-hour volume far exceeds or trails what WebSocket captured `[Inferred from reconciliation.sql:25-35 and pipeline.html:43]`.

```sql
-- dbt/models/marts/reconciliation.sql:1-35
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
official as (
    select
        product_id,
        day,
        volume as official_volume,
        low    as official_low,
        high   as official_high
    from {{ ref('stg_candles') }}
)
select
    o.product_id,
    o.day,
    m.my_volume,
    o.official_volume,
    abs(m.my_volume - o.official_volume) as volume_gap,
    case
        when m.my_volume is null then 'NO_STREAM_DATA'
        when abs(m.my_volume - o.official_volume)
             / nullif(o.official_volume, 0) > 0.5 then 'DIVERGENT'
        else 'OK'
    end as status
from official o
left join my_daily m
    on o.product_id = m.product_id
   and o.day = m.day
```

- **Line-by-line notes:**
  - `:1-19`: Summarizes streaming (`my_daily`) and official daily batch (`official`) independently into clean CTEs on the exact same grain `(product_id, day)`.
  - `:32-35`: Anchors on `official o LEFT JOIN my_daily m` because official batch history stretches back 350+ days while streaming only contains days when `producer.py` was turned on. Any historical day missing stream trades stays visible with `m.my_volume IS NULL` instead of silently disappearing!
  - `:26-31`: Three deterministic classification states (visualized on `Pipeline & QA` and `/metrics/`):
    1. `NO_STREAM_DATA` (`m.my_volume is null`) — batch candle exists, zero streamed trades arrived that UTC day.
    2. `DIVERGENT` — relative volume error `> 0.5` (>50%). Notice `nullif(o.official_volume, 0)` prevents division-by-zero SQL crashes on zero-volume days!
    3. `OK` — streamed volume lies within 50% of official Coinbase exchange volume (`0.5` tolerance intentionally accommodates partial-day local runs — flagged for refinement in Stage 9 `[Inferred]`).
- **Point an interviewer here:** Open `dbt/models/marts/reconciliation.sql:26-35` to explain left-join null preservation, division-by-zero protection (`nullif`), and Lambda-style cross-pipeline completeness checking.

### Self-Test Checkpoint C (dbt Transformations)

1. **Why is `agg_hourly_ohlc.sql` a dbt `table` (`dbt/dbt_project.yml:13-14`) while `stg_trades.sql` is a `view` (`:11-12`)?**
   - *Answer:* Silver `stg_trades` applies lightweight dedup/filtering cleanly on demand without duplicating every raw tick, whereas Gold `agg_hourly_ohlc` crunches thousands of trades into compact indexed hourly bars so Django `/api/ohlc/` responds fast without re-scanning `raw_trades`.
2. **In `dbt/models/marts/reconciliation.sql:33`, what would break if you replaced `LEFT JOIN` with `INNER JOIN`?**
   - *Answer:* Every historical day where the WebSocket producer wasn't running would vanish completely from `analytics.reconciliation`, erasing the `NO_STREAM_DATA` audit state (`analytics/Pipeline & QA` saw `3,201` such days).
3. **Why does `(array_agg(price order by event_time asc))[1]` use index `[1]` instead of `[0]`?**
   - *Answer:* PostgreSQL SQL arrays are **1-indexed**, unlike Python/JavaScript arrays.

---

## Part D: Dashboard Backend & Serving Layer (Files 10–14 · Box `13`, Arrows `N`–`Q`, `T`)

### File 10: `dashboard/config/settings.py` (`dashboard/config/settings.py:1-110`)

- **Role:** Central Django settings module inside **Box `13`** controlling apps, middleware, database switching, static asset delivery, and HTTPS security defaults.
- **Why it exists:** Allows one codebase to run against PostgreSQL locally/in Docker, switch instantaneously to local SQLite during zero-infra CI runs, and serve compiled static files cleanly via WhiteNoise under Gunicorn `[From commits/docs: README.md:15-24, .github/workflows/ci.yml]`.

```python
# dashboard/config/settings.py:1-45
import os
from pathlib import Path

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent.parent
REPO_ROOT = BASE_DIR.parent

load_dotenv(REPO_ROOT / ".env")

SECRET_KEY = os.getenv(
    "DJANGO_SECRET_KEY",
    "dev-only-crypto-lakehouse-secret-key",
)

DEBUG = os.getenv("DJANGO_DEBUG", "true").lower() in ("1", "true", "yes")

ALLOWED_HOSTS = [
    h.strip()
    for h in os.getenv("DJANGO_ALLOWED_HOSTS", "localhost,127.0.0.1").split(",")
    if h.strip()
]

INSTALLED_APPS = [
    "django.contrib.admin",
    "django.contrib.auth",
    "django.contrib.contenttypes",
    "django.contrib.sessions",
    "django.contrib.messages",
    "django.contrib.staticfiles",
    "lakehouse",
]

MIDDLEWARE = [
    "django.middleware.security.SecurityMiddleware",
    "whitenoise.middleware.WhiteNoiseMiddleware",
    "django.contrib.sessions.middleware.SessionMiddleware",
    "django.middleware.common.CommonMiddleware",
    "django.middleware.csrf.CsrfViewMiddleware",
    "django.contrib.auth.middleware.AuthenticationMiddleware",
    "django.contrib.messages.middleware.MessageMiddleware",
    "django.middleware.clickjacking.XFrameOptionsMiddleware",
]

ROOT_URLCONF = "config.urls"
```

```python
# dashboard/config/settings.py:65-110
if os.getenv("DJANGO_DB_ENGINE") == "sqlite":
    DATABASES = {
        "default": {
            "ENGINE": "django.db.backends.sqlite3",
            "NAME": BASE_DIR / "db.sqlite3",
        }
    }
else:
    DATABASES = {
        "default": {
            "ENGINE": "django.db.backends.postgresql",
            "NAME": os.getenv("PG_DB", "warehouse"),
            "USER": os.getenv("PG_USER", "lake"),
            "PASSWORD": os.getenv("PG_PASSWORD", "lakepass"),
            "HOST": os.getenv("PG_HOST", "localhost"),
            "PORT": os.getenv("PG_PORT", "5432"),
        }
    }

AUTH_PASSWORD_VALIDATORS = [
    {"NAME": "django.contrib.auth.password_validation.UserAttributeSimilarityValidator"},
    {"NAME": "django.contrib.auth.password_validation.MinimumLengthValidator"},
    {"NAME": "django.contrib.auth.password_validation.CommonPasswordValidator"},
    {"NAME": "django.contrib.auth.password_validation.NumericPasswordValidator"},
]

LANGUAGE_CODE = "en-us"
TIME_ZONE = "UTC"
USE_I18N = True
USE_TZ = True

STATIC_URL = "static/"
STATIC_ROOT = BASE_DIR / "staticfiles"
STORAGES = {
    "default": {"BACKEND": "django.core.files.storage.FileSystemStorage"},
    "staticfiles": {"BACKEND": "whitenoise.storage.CompressedStaticFilesStorage"},
}

if not DEBUG:
    SECURE_PROXY_SSL_HEADER = ("HTTP_X_FORWARDED_PROTO", "https")
    SESSION_COOKIE_SECURE = os.getenv("DJANGO_COOKIE_SECURE", "true").lower() == "true"
    CSRF_COOKIE_SECURE = os.getenv("DJANGO_COOKIE_SECURE", "true").lower() == "true"
    SECURE_SSL_REDIRECT = os.getenv("DJANGO_SSL_REDIRECT", "false").lower() == "true"
    SECURE_HSTS_SECONDS = int(os.getenv("DJANGO_HSTS_SECONDS", "31536000"))

DEFAULT_AUTO_FIELD = "django.db.models.BigAutoField"
```

- **Key highlights:**
  - `:35-36`: Places `WhiteNoiseMiddleware` right after `SecurityMiddleware` so Gunicorn serves `logo.jpg` and Django Admin CSS directly without needing Nginx (`CompressedStaticFilesStorage` at `:100`). Note `:36` runs without `collectstatic` when `DEBUG=True`, and in Docker (`dashboard/Dockerfile`), `collectstatic` pre-populates `STATIC_ROOT` (`staticfiles/`).
  - `:65-82`: `DJANGO_DB_ENGINE == "sqlite"` unlocks fast automated tests in GitHub Actions (`.github/workflows/ci.yml`) without booting Postgres! Notice in production (`else`), default Postgres env names (`PG_HOST`, `PG_PORT`, `PG_DB`, `PG_USER`, `PG_PASSWORD`) match `ingestion/db.py:13-17`.
  - `:92-94`: Locks timezone to `UTC` (`TIME_ZONE = "UTC"`) matching Coinbase timestamps and PostgreSQL `TIMESTAMPTZ`.
  - `:103-108`: Production HTTPS hardening activates automatically whenever `DJANGO_DEBUG=false`, while allowing `DJANGO_COOKIE_SECURE=false` override for HTTP localhost Docker previews (`docker-compose.yml` env defaults).
- **Point an interviewer here:** Open `dashboard/config/settings.py:35-36`, `dashboard/config/settings.py:65-82`, `dashboard/config/settings.py:103-108` to show CI database switching, static serving, and TLS reverse-proxy headers (`X-Forwarded-Proto`).

---

### File 11: `dashboard/lakehouse/currency.py` (`dashboard/lakehouse/currency.py:1-144`)

- **Role:** Handles FX pair decomposition (`BTC-USD` -> `BTC`, `USD`), quote filtering, thread-safe Coinbase FX caching (**Arrow `P`** -> **Box `2`**), and USD-pivot multi-currency conversion.
- **Why it exists:** Market Overview displays pairs quoted natively in `USD`, `EUR`, and `GBP`, yet lets the user view every asset unified into `USD`, `EUR`, `GBP`, `INR`, or `JPY` accurately without calling Coinbase on every HTTP request `[Inferred from cache TTL and convert_amount USD pivot]`.

```python
# dashboard/lakehouse/currency.py:1-80
from __future__ import annotations

import os
import threading
import time
from typing import Any

import requests

_DEFAULT_PAIRS_CSV = (
    "BTC-USD,ETH-USD,SOL-USD,"
    "BTC-EUR,ETH-EUR,BTC-GBP,"
    "XRP-USD,ADA-USD,DOGE-USD"
)


def parse_configured_pairs(raw: str | None = None) -> list[str]:
    """Parse comma-separated trading pairs from env without duplicates."""
    source = raw if raw is not None else os.getenv("CRYPTO_PAIRS", _DEFAULT_PAIRS_CSV)
    seen: list[str] = []
    for item in source.split(","):
        cleaned = item.strip().upper()
        if cleaned and cleaned not in seen:
            seen.append(cleaned)
    return seen


DEFAULT_PAIRS = parse_configured_pairs()
DISPLAY_CURRENCIES = ("NATIVE", "USD", "EUR", "GBP", "INR", "JPY")
SUPPORTED_FX_CODES = ("EUR", "GBP", "INR", "JPY", "USD", "USDC", "USDT")

CURRENCY_SYMBOLS = {
    "USD": "$",
    "EUR": "€",
    "GBP": "£",
    "INR": "₹",
    "JPY": "¥",
    "BTC": "₿",
    "ETH": "Ξ",
}

_FX_LOCK = threading.Lock()
_FX_CACHE: dict[str, Any] = {"timestamp": 0.0, "rates": {"USD": 1.0}, "live": False}
_FX_TTL_SECONDS = 300
_FX_SESSION = requests.Session()


def pair_base_currency(pair: str) -> str:
    """Return the base asset code from a trading pair (e.g., BTC from BTC-USD)."""
    return pair.split("-", 1)[0] if "-" in pair else pair


def pair_quote_currency(pair: str) -> str:
    """Return the quote currency code from a trading pair (e.g., USD from BTC-USD)."""
    return pair.split("-", 1)[1] if "-" in pair else "USD"


def currency_symbol(code: str) -> str:
    """Return the display symbol for a currency code, falling back to the code prefix."""
    return CURRENCY_SYMBOLS.get(code, f"{code} ")


def get_quote_currencies(pairs: list[str]) -> list[str]:
    """Return ordered unique quote currencies across available pairs."""
    seen: list[str] = []
    for pair in pairs:
        quote = pair_quote_currency(pair)
        if quote not in seen:
            seen.append(quote)
    return seen


def filter_pairs_by_quote(pairs: list[str], quote: str) -> list[str]:
    """Filter pairs by quote currency unless quote is ALL/empty."""
    if not quote or quote.upper() == "ALL":
        return list(pairs)
    target = quote.upper()
    filtered = [p for p in pairs if pair_quote_currency(p) == target]
    return filtered if filtered else list(pairs)
```

```python
# dashboard/lakehouse/currency.py:82-144
def resolve_effective_currency(
    from_currency: str,
    display_currency: str,
    fx_rates: dict[str, float],
) -> str:
    """Resolve the effective currency after checking FX rate availability."""
    if (
        display_currency == "NATIVE"
        or from_currency not in fx_rates
        or display_currency not in fx_rates
    ):
        return from_currency
    return display_currency


def convert_amount(
    amount: float | None,
    from_currency: str,
    to_currency: str,
    fx_rates: dict[str, float],
) -> float | None:
    """Convert an amount between currencies via USD pivot; returns None if rate is missing."""
    if amount is None:
        return None
    if to_currency == "NATIVE" or from_currency == to_currency:
        return float(amount)
    from_rate = fx_rates.get(from_currency)
    to_rate = fx_rates.get(to_currency)
    if not from_rate or not to_rate or from_rate <= 0 or to_rate <= 0:
        return None
    return (float(amount) / from_rate) * to_rate


def get_fx_rates(force_refresh: bool = False) -> tuple[dict[str, float], bool]:
    """Fetch USD-based exchange rates from Coinbase public API with thread-safe TTL cache."""
    now = time.monotonic()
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
        resp.raise_for_status()
        raw_rates = resp.json()["data"]["rates"]
        parsed: dict[str, float] = {"USD": 1.0}
        for code in SUPPORTED_FX_CODES:
            if code in raw_rates:
                parsed[code] = float(raw_rates[code])
        with _FX_LOCK:
            _FX_CACHE["rates"] = parsed
            _FX_CACHE["timestamp"] = now
            _FX_CACHE["live"] = True
        return dict(parsed), True
    except (requests.RequestException, KeyError, ValueError, TypeError):
        with _FX_LOCK:
            return dict(_FX_CACHE["rates"]), bool(_FX_CACHE["live"])
```

- **Line-by-line highlights:**
  - `:42-45`: Protects an in-process cache dict across Gunicorn worker threads (`_FX_LOCK`) with `time.monotonic()` (immune to wall-clock NTP jumps) and `_FX_TTL_SECONDS = 300`. Notice `_FX_SESSION.get(...)` (`:127`) intentionally happens *outside* the lock so an incoming 3-second HTTP call doesn't serialize other request threads that already read cache or timeout safely!
  - `:82-94`: **Honest fallback (`resolve_effective_currency`):** If FX rates are temporarily unavailable (`display_currency not in fx_rates`), it keeps `from_currency` (say `EUR` for `BTC-EUR`) so the UI never stamps a `$` symbol onto an unconverted Euro number!
  - `:97-112`: **USD-pivot formula (`(amount / from_rate) * to_rate`):** Because Coinbase quotes `1 USD = X currency`, dividing an `EUR` price by `fx_rates["EUR"]` normalizes to `USD`, then multiplying by `fx_rates["INR"]` gives `INR` cleanly — zero `N×N` FX pair matrices needed.
  - `:142-144`: On network failure (`timeout=3` or `RequestException`), returns shallow copy of last known rates (or `{"USD": 1.0}` with `live=False`) so the dashboard never HTTP-500s on external API blips.
- **Point an interviewer here:** Open `dashboard/lakehouse/currency.py:82-112`, `dashboard/lakehouse/currency.py:115-144` for safe currency symbol fallback, lock-free network I/O outside `threading.Lock`, and monotonic TTL caching.

---

### File 12: `dashboard/lakehouse/repository.py` (`dashboard/lakehouse/repository.py:1-339`)

- **Role:** Pure data-access layer (**Box `13`**) isolating all SQL queries into PostgreSQL Bronze (`public.raw_*`, **Arrow `N`**) and dbt Silver/Gold (`analytics.*`, **Arrow `O`**).
- **Why it exists:** Separates raw parameterized SQL from business logic (`services.py`) and HTTP handling (`views.py`) so tests can unit-mock repository functions cleanly and zero SQL leaks into views `[Inferred from clean layered separation and dashboard/lakehouse/tests.py]`.

#### Block 12.1 — SQL Injection Allowlist, Dict Cursor & Health Counts (`dashboard/lakehouse/repository.py:1-78`)

```python
# dashboard/lakehouse/repository.py:9-78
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


def safe_count(qualified_table: str) -> int | None:
    """Return exact row count for an allowlisted schema-qualified table, or None if missing."""
    if qualified_table not in ALLOWED_COUNT_TABLES:
        raise ValueError(f"Table not in allowlist: {qualified_table}")
    try:
        with connection.cursor() as cursor:
            cursor.execute(f"SELECT COUNT(*) FROM {qualified_table}")
            row = cursor.fetchone()
            return int(row[0]) if row else 0
    except DatabaseError:
        return None


def get_pipeline_status() -> dict[str, Any]:
    """Return PostgreSQL connectivity and row counts across raw and analytics tables."""
    try:
        connection.ensure_connection()
    except DatabaseError as exc:
        return {
            "db_connected": False,
            "error": str(exc),
            "counts": {
                "raw_trades": None,
                "raw_candles": None,
                "fact_trades": None,
                "reconciliation": None,
            },
        }

    return {
        "db_connected": True,
        "error": None,
        "counts": {
            "raw_trades": safe_count("public.raw_trades"),
            "raw_candles": safe_count("public.raw_candles"),
            "fact_trades": safe_count("analytics.fact_trades"),
            "reconciliation": safe_count("analytics.reconciliation"),
        },
    }


def get_pairs() -> list[str]:
    """Return available trading pairs from analytics marts, or default pairs."""
    for table in ("analytics.dim_pair", "analytics.fact_trades", "analytics.reconciliation"):
        try:
            rows = fetch_dicts(f"SELECT DISTINCT product_id FROM {table} ORDER BY product_id")
            pairs = [r["product_id"] for r in rows if r.get("product_id")]
            if pairs:
                return pairs
        except DatabaseError:
            continue
    return list(DEFAULT_PAIRS)
```
- `:9-16,27-37`: Because SQL cannot parameterize a table identifier with `%s`, formatting `f"SELECT COUNT(*) FROM {qualified_table}"` could become SQL injection if ever passed user input. Checking `if qualified_table not in ALLOWED_COUNT_TABLES: raise ValueError(...)` locks table names cleanly to 4 hardcoded constants! Meanwhile, `DatabaseError` returns `None` instead of crashing so `dashboard/lakehouse/templates/lakehouse/base.html:346-350` can show a friendly banner *"waiting for dbt analytics models"* when `public.*` exists before `dbt run`.
- `:68-78`: Degrades gracefully across `dim_pair -> fact_trades -> reconciliation -> DEFAULT_PAIRS` if a user hasn't run streaming or dbt yet.

#### Block 12.2 — Batched Window Queries vs N+1 Avoidance (`dashboard/lakehouse/repository.py:81-191`)

- `:81-94` (`get_hourly_ohlc_rows`) & `:122-135` (`get_daily_volume_rows`): Parameterized `%s` queries on `analytics.agg_hourly_ohlc` and `analytics.agg_daily_volume`.
- `:138-154` (`get_candle_rows`): Queries `ORDER BY day DESC LIMIT %s` then `rows.reverse()` in Python (`:151`) so SQL grabs the *latest* `limit` days cheaply using the descending index, yet charts still plot left-to-right chronologically!

```python
# dashboard/lakehouse/repository.py:157-191
def get_multi_pair_candle_rows(
    pairs: list[str], limit_days: int = 90
) -> dict[str, list[dict[str, Any]]]:
    """Fetch recent daily close candles for multiple pairs in one SQL query."""
    grouped: dict[str, list[dict[str, Any]]] = {pair: [] for pair in pairs}
    if not pairs:
        return grouped
    placeholders = ", ".join(["%s"] * len(pairs))
    try:
        rows = fetch_dicts(
            f"""
            SELECT product_id, day, open, close, volume
            FROM (
                SELECT
                    product_id,
                    day,
                    open,
                    close,
                    volume,
                    ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY day DESC) AS rn
                FROM analytics.stg_candles
                WHERE product_id IN ({placeholders})
            ) ranked
            WHERE rn <= %s
            ORDER BY product_id, day ASC
            """,
            (*pairs, limit_days),
        )
        for row in rows:
            pid = row.pop("product_id", None)
            if pid in grouped:
                grouped[pid].append(row)
    except DatabaseError:
        pass
    return grouped
```
- `:164-184`: **Eliminates N+1 DB round-trips:** Instead of looping 9 SQL queries (`SELECT ... LIMIT %s` per pair), executes **one** window query (`ROW_NUMBER() OVER (PARTITION BY product_id ORDER BY day DESC)`) with parameterized `IN (%s, %s, ...)`, keeping Overview sparklines and multi-pair performance fast `[Inferred]`. `get_multi_pair_hourly_ohlc_rows` (`:97-119`) applies the same single-query batching pattern.

#### Block 12.3 — Reconciliation, Raw Ticks, and Layered Overview Aggregation (`dashboard/lakehouse/repository.py:194-339`)

- `:194-240`: `get_reconciliation_rows` (supports optional `pair` filter or global top `N`) and `get_reconciliation_health_counts` (`GROUP BY status` across `OK`, `DIVERGENT`, `NO_STREAM_DATA`, `TOTAL`).
- `:243-278`: Compare `get_recent_trade_rows` (queries **dbt Gold** `analytics.fact_trades` for clean deduplicated history) vs `get_raw_trade_points` (queries **Bronze** `public.raw_trades` directly with `WHERE price > 0 AND size > 0 ORDER BY event_time DESC LIMIT %s` + `rows.reverse()` for sub-second live streaming charts without waiting for `dbt run`).

```python
# dashboard/lakehouse/repository.py:281-339
def get_overview_aggregates() -> tuple[
    dict[str, float], dict[str, float], dict[str, int], dict[str, str]
]:
    """Fetch latest prices, volume totals, trade counts, and recon statuses across all pairs."""
    latest_prices: dict[str, float] = {}
    stream_volumes: dict[str, float] = {}
    trade_counts: dict[str, int] = {}
    recon_statuses: dict[str, str] = {}

    try:
        for r in fetch_dicts(
            """
            SELECT DISTINCT ON (product_id) product_id, close
            FROM analytics.stg_candles
            ORDER BY product_id, day DESC
            """
        ):
            latest_prices[r["product_id"]] = float(r["close"])
    except DatabaseError:
        pass

    try:
        for r in fetch_dicts(
            """
            SELECT DISTINCT ON (product_id) product_id, close
            FROM analytics.agg_hourly_ohlc
            ORDER BY product_id, hour DESC
            """
        ):
            latest_prices[r["product_id"]] = float(r["close"])
    except DatabaseError:
        pass

    try:
        for r in fetch_dicts(
            """
            SELECT product_id, SUM(total_volume) AS vol, SUM(trade_count) AS trades
            FROM analytics.agg_daily_volume
            GROUP BY product_id
            """
        ):
            stream_volumes[r["product_id"]] = float(r["vol"])
            trade_counts[r["product_id"]] = int(r["trades"])
    except DatabaseError:
        pass

    try:
        for r in fetch_dicts(
            """
            SELECT DISTINCT ON (product_id) product_id, status
            FROM analytics.reconciliation
            ORDER BY product_id, day DESC
            """
        ):
            recon_statuses[r["product_id"]] = r["status"]
    except DatabaseError:
        pass

    return latest_prices, stream_volumes, trade_counts, recon_statuses
```
- `:290-312`: Notice the **layered dictionary overwrite**: first loads baseline latest daily candle `close` from `analytics.stg_candles`, then overwrites each pair present in `analytics.agg_hourly_ohlc` using PostgreSQL `DISTINCT ON (product_id)` ordered by `hour DESC`!
- **Point an interviewer here:** Open `dashboard/lakehouse/repository.py:9-37` (`ALLOWED_COUNT_TABLES` + `safe_count`), `:167-184` (batched `ROW_NUMBER()` sparkline query), and `:290-312` (`DISTINCT ON` price layering).

---

### File 13: `dashboard/lakehouse/services.py` (`dashboard/lakehouse/services.py:1-432`)

- **Role:** Application service layer (**Box `13`**) sitting between HTTP views and raw DB/API helpers, performing FX conversion, percentage math, hybrid stream/REST fallback (**Arrows `N`, `O`, `P`**), and Prometheus exposition formatting (**Arrow `T`**).
- **Why it exists:** Keeps SQL queries currency-agnostic in `repository.py` and HTTP views thin in `views.py`, while orchestrating complex multi-source logic (such as falling back from Postgres to Coinbase Spot) in one testable module `[Inferred]`.

#### Block 13.1 — Re-exports, Serialization & FX Conversion Wrappers (`dashboard/lakehouse/services.py:51-162`, `dashboard/lakehouse/services.py:196-216`)

- `:51-64`: Clean pass-through wrappers (`_safe_count`, `_get_raw_trade_points`, `get_live_coinbase_ticker`) enabling easy mocking in `dashboard/lakehouse/tests.py` (`patch("lakehouse.services....")`).
- `:73-98, 101-114, 145-161, 196-216`: `_convert_ohlc_rows`, `get_daily_volume`, `get_historical_candles`, `get_recent_trades` all convert `datetime`/`date` to ISO strings via `_serialize_iso` and multiply native prices (`from_curr = pair_quote_currency(pair)`) into `display_currency` using `convert_amount`.
- `:117-142` (`get_reconciliation`, `get_reconciliation_health`): Computes signed relative percent diff (`diff_pct = ((my_volume - official_volume) / official_volume) * 100.0`) and `ok_pct = OK / (OK + DIVERGENT) * 100.0` (excluding `NO_STREAM_DATA` days from the streamed health numerator/denominator so 350 historical backfill days don't drown out active streaming health!).

#### Block 13.2 — Normalized Multi-Pair Performance & Overview Assembly (`dashboard/lakehouse/services.py:164-263`)

```python
# dashboard/lakehouse/services.py:164-193
def get_multi_pair_candle_performance(
    pairs: list[str],
    days: int = 30,
    display_currency: str = "NATIVE",
    fx_rates: dict[str, float] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Return normalized daily close points for multiple pairs from stg_candles."""
    rates = fx_rates or {"USD": 1.0}
    grouped = repository.get_multi_pair_candle_rows(pairs, limit_days=days)
    result: dict[str, list[dict[str, Any]]] = {}
    for pair, rows in grouped.items():
        from_curr = pair_quote_currency(pair)
        points: list[dict[str, Any]] = []
        base_close: float | None = None
        for row in rows:
            converted = convert_amount(row.get("close"), from_curr, display_currency, rates)
            price = converted if converted is not None else float(row["close"])
            if base_close is None and price > 0:
                base_close = price
            pct_change = ((price - base_close) / base_close * 100.0) if base_close else 0.0
            points.append(
                {
                    "day": _serialize_iso(row.get("day")),
                    "close": price,
                    "pct_change": round(pct_change, 2),
                    "volume": float(row.get("volume") or 0.0),
                }
            )
        result[pair] = points
    return result
```
- `:177-183`: Picks the first positive converted close price in the requested window (`7D`, `14D`, `30D`, `90D`) as `base_close` (0% baseline), so BTC (~$60k), ETH (~$1.7k), and SOL (~$130) plot fairly on the same percentage Y-axis!
- `:219-263` (`get_multi_pair_overview`): Joins aggregates with 14-day sparklines and computes `change_24h_pct = ((candles[-1] - candles[-2]) / candles[-2]) * 100` (`:243-246`).

#### Block 13.3 — 120s Freshness Gate, Hybrid Spot Fallback & Prometheus Metrics (`dashboard/lakehouse/services.py:280-432`)

```python
# dashboard/lakehouse/services.py:280-432
def _is_recent_timestamp(ts: Any, max_age_seconds: int = 120) -> bool:
    """Return True when a timestamp is within max_age_seconds of the current UTC time."""
    if ts is None:
        return False
    if isinstance(ts, str):
        try:
            ts = datetime.fromisoformat(ts)
        except ValueError:
            return False
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=UTC)
    return (datetime.now(UTC) - ts).total_seconds() <= max_age_seconds


def _convert_live_points(
    raw_points: list[dict[str, Any]],
    from_curr: str,
    target_currency: str,
    rates: dict[str, float],
) -> list[dict[str, Any]]:
    """Convert raw trade rows into currency-adjusted live chart points."""
    converted_points: list[dict[str, Any]] = []
    for row in raw_points:
        price_val = convert_amount(row.get("price"), from_curr, target_currency, rates)
        notional_val = convert_amount(row.get("notional_value"), from_curr, target_currency, rates)
        converted_points.append(
            {
                "trade_id": row.get("trade_id"),
                "side": row.get("side"),
                "size": float(row["size"]) if row.get("size") is not None else None,
                "price": price_val if price_val is not None else float(row["price"]),
                "notional_value": notional_val,
                "event_time": _serialize_iso(row.get("event_time")),
            }
        )
    return converted_points


def _resolve_latest_tick(
    pair: str,
    source_mode: str,
    raw_is_fresh: bool,
    converted_points: list[dict[str, Any]],
    from_curr: str,
    target_currency: str,
    rates: dict[str, float],
) -> tuple[dict[str, Any] | None, str]:
    """Select the latest live tick and source label from Coinbase spot or Postgres stream."""
    if source_mode == "coinbase" or (source_mode == "auto" and not raw_is_fresh):
        ticker = get_live_coinbase_ticker(pair)
        if ticker is not None:
            ticker_price = convert_amount(ticker["price"], from_curr, target_currency, rates)
            bid_val = convert_amount(ticker.get("bid"), from_curr, target_currency, rates)
            ask_val = convert_amount(ticker.get("ask"), from_curr, target_currency, rates)
            return (
                {
                    "trade_id": ticker.get("trade_id"),
                    "side": "ticker",
                    "size": ticker.get("size"),
                    "price": ticker_price if ticker_price is not None else ticker["price"],
                    "bid": bid_val if bid_val is not None else ticker.get("bid"),
                    "ask": ask_val if ask_val is not None else ticker.get("ask"),
                    "volume_24h": ticker.get("volume_24h"),
                    "event_time": ticker["event_time"],
                },
                "coinbase_ticker",
            )

    if converted_points:
        last_pt = converted_points[-1]
        return (
            {
                "trade_id": last_pt["trade_id"],
                "side": last_pt["side"],
                "size": last_pt["size"],
                "price": last_pt["price"],
                "bid": None,
                "ask": None,
                "volume_24h": None,
                "event_time": last_pt["event_time"],
            },
            "postgres_stream" if raw_is_fresh else "postgres_cached",
        )
    return None, "unavailable"


def get_live_stream_snapshot(
    pair: str,
    display_currency: str = "NATIVE",
    fx_rates: dict[str, float] | None = None,
    source_mode: str = "auto",
    limit: int = 60,
) -> dict[str, Any]:
    """Return live price tick and rolling stream series from Postgres and/or Coinbase."""
    from_curr = pair_quote_currency(pair)
    rates = fx_rates or {"USD": 1.0}
    target_currency = resolve_effective_currency(from_curr, display_currency, rates)

    raw_points = [] if source_mode == "coinbase" else _get_raw_trade_points(pair, limit=limit)
    latest_raw_dt = raw_points[-1]["event_time"] if raw_points else None
    raw_is_fresh = _is_recent_timestamp(latest_raw_dt, max_age_seconds=120)
    converted_points = _convert_live_points(raw_points, from_curr, target_currency, rates)
    latest, source = _resolve_latest_tick(
        pair, source_mode, raw_is_fresh, converted_points, from_curr, target_currency, rates
    )

    return {
        "pair": pair,
        "source": source,
        "effective_currency": target_currency,
        "currency_symbol": currency_symbol(target_currency),
        "raw_trades_total": _safe_count("public.raw_trades"),
        "latest": latest,
        "points": converted_points,
        "server_time": datetime.now(UTC).isoformat(),
    }


def get_prometheus_metrics() -> str:
    """Render Prometheus text exposition metrics for pipeline and reconciliation health."""
    status = get_pipeline_status()
    db_up = 1 if status["db_connected"] else 0
    counts = status["counts"]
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
    return "\n".join(lines) + "\n"
```
- `:328-363`: **Hybrid Live Resolution Engine (`_resolve_latest_tick`):** If `source_mode == "coinbase"` OR (`"auto"` and Postgres trades are stale `> 120s`), queries Coinbase Exchange Spot (`/products/{pair}/ticker`, `Box 2`, Arrow `P`) and returns `"coinbase_ticker"` with Bid/Ask spread! If Coinbase HTTP fails (`ticker is None`), degrades cleanly to `"postgres_cached"` (`:361`) so Live Stream still displays the last known Postgres point rather than blanking out.
- `:398-432`: Builds standard Prometheus `0.0.4` exposition gauges directly in stdlib Python — zero third-party `prometheus_client` daemon state or dependency required `[Inferred]`.
- **Point an interviewer here:** Open `dashboard/lakehouse/services.py:318-395` to trace the 120-second Postgres freshness gate and Coinbase Spot fallback, and `:398-432` for dependency-free Prometheus instrumentation.

---

### File 14: `dashboard/lakehouse/views.py` (`dashboard/lakehouse/views.py:1-459`)

- **Role:** HTTP boundary of **Box `13`** receiving browser page requests, AJAX polling calls (**Arrow `Q`**), health checks, and Prometheus scrapes (**Arrow `T`**).
- **Why it exists:** Sanitizes untrusted GET query parameters defensively, constructs unified navigation/filter context once via `_base_context`, and renders either SSR templates or lightweight `JsonResponse`/`HttpResponse` payloads `[Inferred]`.

#### Block 14.1 — Defensive Query Parsing & `_base_context` (`dashboard/lakehouse/views.py:7-121`)

```python
# dashboard/lakehouse/views.py:7-108
def _selected_pair(request, pairs: list[str]) -> str:
    """Resolve the active trading pair from query params, defaulting to BTC-USD."""
    pair = (request.GET.get("pair") or "").upper()
    if pair and pair in pairs:
        return pair
    if "BTC-USD" in pairs:
        return "BTC-USD"
    return pairs[0] if pairs else "BTC-USD"


def _selected_quote(request, quote_currencies: list[str]) -> str:
    """Resolve the active quote currency filter from query params."""
    quote = (request.GET.get("quote") or "ALL").upper()
    if quote == "ALL" or quote in quote_currencies:
        return quote
    return "ALL"


def _selected_display_currency(request) -> str:
    """Resolve the requested FX display currency from query params."""
    curr = (request.GET.get("currency") or "NATIVE").upper()
    return curr if curr in services.DISPLAY_CURRENCIES else "NATIVE"


def _parse_int_param(request, name: str, default: int, minimum: int, maximum: int) -> int:
    """Safely parse and clamp an integer query parameter with fallback to default."""
    raw = request.GET.get(name)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError:
        return default
    return min(maximum, max(minimum, value))


def _resolve_display_fx(request) -> tuple[str, dict[str, float], bool]:
    """Return display currency code, USD FX rates map, and live-rate indicator."""
    display_currency = _selected_display_currency(request)
    if display_currency == "NATIVE":
        return display_currency, {"USD": 1.0}, False
    fx_rates, fx_live = services.get_fx_rates()
    return display_currency, fx_rates, fx_live


def _selected_compare_pairs(
    request, filtered_pairs: list[str], primary_pair: str
) -> list[str]:
    """Resolve up to 5 comparison pairs, leading with primary_pair and major benchmarks."""
    requested: list[str] = []
    for raw in request.GET.getlist("compare"):
        candidate = raw.strip().upper()
        if candidate in filtered_pairs and candidate not in requested:
            requested.append(candidate)
    if requested:
        return requested[:5]

    ordered: list[str] = []
    if primary_pair in filtered_pairs:
        ordered.append(primary_pair)
    for candidate in ("BTC-USD", "ETH-USD", "SOL-USD", *filtered_pairs):
        if len(ordered) >= 3:
            break
        if candidate in filtered_pairs and candidate not in ordered:
            ordered.append(candidate)
    return ordered


def _base_context(request, active_tab: str) -> dict:
    """Build shared navigation, filter, and FX context across all dashboard tabs."""
    status = services.get_pipeline_status()
    all_pairs = services.get_pairs() if status["db_connected"] else list(services.DEFAULT_PAIRS)
    quote_currencies = services.get_quote_currencies(all_pairs)
    selected_quote = _selected_quote(request, quote_currencies)
    filtered_pairs = services.filter_pairs_by_quote(all_pairs, selected_quote)
    pair = _selected_pair(request, filtered_pairs)
    compare_pairs = _selected_compare_pairs(request, filtered_pairs, pair)

    display_currency, fx_rates, fx_live = _resolve_display_fx(request)
    effective_currency = services.resolve_effective_currency(
        services.pair_quote_currency(pair), display_currency, fx_rates
    )
    curr_symbol = services.currency_symbol(effective_currency)
    query_suffix = f"?pair={pair}&quote={selected_quote}&currency={display_currency}"

    return {
        "active_tab": active_tab,
        "status": status,
        "all_pairs": all_pairs,
        "pairs": filtered_pairs,
        "selected_pair": pair,
        "quote_currencies": quote_currencies,
        "selected_quote": selected_quote,
        "display_currencies": services.DISPLAY_CURRENCIES,
        "selected_currency": display_currency,
        "effective_currency": effective_currency,
        "currency_symbol": curr_symbol,
        "fx_rates": fx_rates,
        "fx_live": fx_live,
        "compare_pairs": compare_pairs,
        "query_suffix": query_suffix,
    }
```
- `:7-40`: Whitelist-validates every GET parameter against known valid pairs/quotes/currencies and safely parses/clamps integers (`?days=9999` clamps cleanly to `365`; `?days=abc` returns `default` instead of throwing unhandled `ValueError` HTTP 500!).
- `:46-47`: Skips calling Coinbase FX network API altogether when `currency=NATIVE` (fast path).
- `:64-72`: Ensures whichever `Base Asset` the user selects leads the comparison curve array (`ordered[0]`), followed by benchmarks `"BTC-USD"`, `"ETH-USD"`, `"SOL-USD"` up to 3 lines cleanly (or up to 5 when `?compare=...` is explicitly passed via URL).
- `:78`: **Zero-DB bootstrap safeguard:** If PostgreSQL isn't reachable yet (`not status["db_connected"]`), `_base_context` avoids calling `services.get_pairs()` and defaults cleanly to `DEFAULT_PAIRS`, allowing the HTML banner at `dashboard/lakehouse/templates/lakehouse/base.html:340-345` to render HTTP `200` gracefully!

#### Block 14.2 — HTML Page Views & API/Metrics Handlers (`dashboard/lakehouse/views.py:124-459`)

- **Overview (`:124-168`):** Checks `if ctx["status"]["db_connected"]:` before hitting PostgreSQL queries; falls back cleanly to `_empty_live_snapshot(ctx)` (`:111-121`) if Postgres is down so users see informative alert banners instead of Django tracebacks.
- **Live Stream (`:171-207`):** Resolves live snapshot + `18` recent deduplicated trades (`analytics.fact_trades`) + `24h` percent change (`get_multi_pair_overview([pair])`).
- **Analytics & OHLC (`:210-265`):** Validates `zoom` against `{"1W": 7, "1M": 30, "1Y": 365, "ALL": 365}`, validates `perf_days` against `(7, 30, 90)`, checks `show_hourly = request.GET.get("hourly") == "1"`, reverses `reconciliation` chronologically into `recon_desc` (`:240`), and computes `avg_official` and `avg_stream` (`:241-250`).
- **Pipeline & QA (`:268-310`):** Fetches latest `25` reconciliation rows (`None` pair filter -> all pairs), health percentages, and builds the `api_endpoints` display list preserving `ctx["query_suffix"]` (`:290-307`).
- **Health API (`:313-316`):** Returns **HTTP `503`** (`Service Unavailable`) when `not status["db_connected"]` and **`200`** when connected — designed specifically for orchestrator/Docker health probes `[Inferred from status code split]`.
- **Market / Candle / Live APIs (`:319-451`):**
  - `pairs_api`, `currencies_api`, `overview_api`, `ohlc_api`, `candles_api` (`days` clamped `1..365`, default `350`), `performance_api` (`days` clamped `1..365`, default `30`), `reconciliation_api`, `daily_volume_api`.
  - `live_api` (`:437-451`): Clamps `source_mode` strictly to `("auto", "postgres", "coinbase")` and returns `services.get_live_stream_snapshot(...)`.
- **Prometheus Metrics (`:454-459`):**
  ```python
  # dashboard/lakehouse/views.py:454-459
  def metrics_view(request):
      """Expose Prometheus-compatible warehouse and reconciliation metrics."""
      return HttpResponse(
          services.get_prometheus_metrics(),
          content_type="text/plain; version=0.0.4; charset=utf-8",
      )
  ```

  Sets the exact `text/plain; version=0.0.4; charset=utf-8` MIME header required by Prometheus scrapers (**Arrow `T`**).
- **Point an interviewer here:** Open `dashboard/lakehouse/views.py:75-108` (`_base_context` DB-down safe navigation), `:31-40` (`_parse_int_param` clamping), and `:313-316` (`health_api` `200`/`503` readiness semantics).

### Self-Test Checkpoint D (Django Backend)

1. **Why does `dashboard/lakehouse/currency.py:126-140` run `requests.get()` outside `with _FX_LOCK:`?**
   - *Answer:* Holding a thread lock across a 3-second network call would stall every concurrent Gunicorn worker thread waiting to convert currencies; reading cache fast under the lock and writing refreshed rates briefly under the lock avoids lock contention.
2. **How does `safe_count` (`dashboard/lakehouse/repository.py:27-37`) make dynamic table-name SQL safe against injection?**
   - *Answer:* It rejects any argument not strictly inside `ALLOWED_COUNT_TABLES = frozenset({...})` (`ValueError`) before building the `SELECT COUNT(*) FROM ...` string.
3. **Why does `/api/health/` return HTTP `503` when Postgres is unreachable while `/` (`overview_view`) still returns HTTP `200`?**
   - *Answer:* Container health probes and uptime monitors rely on HTTP `5xx` to flag broken backends (`health_api`, `dashboard/lakehouse/views.py:316`), whereas human visitors loading `/` get a rendered page displaying the banner *"Warehouse Postgres is not reachable"* instead of a raw browser error page (`dashboard/lakehouse/templates/lakehouse/base.html:340-345`, `dashboard/lakehouse/views.py:131-148`).
4. **In `dashboard/lakehouse/services.py:366-395`, why does `raw_points` query `public.raw_trades` while `live_view` queries `analytics.fact_trades` for `recent_trades`?**
   - *Answer:* Live chart plotting prioritizes sub-second freshness straight from Bronze (`raw_trades`, Box `9`), while the audit/trades table shows cleaned, deduplicated rows from the dbt Gold mart (`fact_trades`, Box `11`) `[Inferred]`.

---

## New Terms Introduced in Stage 5

| Term | Plain-English Definition | Analogous Picture | Where Used in This Repo |
|---|---|---|---|
| **Poison Pill Message** | One corrupt or malformed event in a message queue that repeatedly crashes a naive consumer and halts the entire stream. | One jammed package on a conveyor belt stopping every parcel behind it until someone adds a reject chute. | `ingestion/consumer.py:83-87` (`try ... except (KeyError, TypeError, ValueError)`) |
| **`psycopg2.extras.execute_values`** | Helper that packs hundreds of Python row tuples into a single multi-value SQL `INSERT ... VALUES (...), (...), ...` statement. | Sending one moving truck with 350 boxes instead of making 350 separate car trips. | `airflow/dags/daily_candles_dag.py:81-86` |
| **DBT `post_hook`** | SQL statement configured inside a dbt model (`{{ config(post_hook=...) }}`) that runs automatically right after dbt recreates the table/view. | Automatically tightening bolts after assembling a new table every morning. | `dbt/models/marts/agg_hourly_ohlc.sql:1-7` |
| **PostgreSQL `array_agg(...)[1]`** | Aggregates column values in sorted order into a 1-indexed array and picks the first item (`[1]`) to get earliest/latest price per group. | Lining up hourly sticky notes by time and reading only the very first (or last) note in the stack. | `dbt/models/marts/agg_hourly_ohlc.sql:14`, `dbt/models/marts/agg_hourly_ohlc.sql:17` |
| **`NULLIF(x, 0)`** | Standard SQL function that turns `0` into `NULL` so dividing by zero yields `NULL` cleanly rather than crashing the query. | Putting a safety fuse in a calculator that outputs "blank" instead of "Error" when dividing by zero. | `dbt/models/marts/reconciliation.sql:29` |
| **SQL Identifier Allowlist (`frozenset`)** | Hardcoded set of permitted table/column names checked before formatting any SQL identifier dynamically. | A bouncer with a fixed VIP list rather than letting visitors write their own table names. | `dashboard/lakehouse/repository.py:9-16`, `dashboard/lakehouse/repository.py:29-30` |
| **`DISTINCT ON (col)`** | PostgreSQL-specific `SELECT` extension returning strictly the first row per group according to `ORDER BY`, ideal for "latest record per pair". | Grabbing just the top card from each sorted deck per currency pair. | `dashboard/lakehouse/repository.py:293`, `dashboard/lakehouse/repository.py:305`, `dashboard/lakehouse/repository.py:330` |
| **USD-Pivot Currency Math** | Converting currency A -> USD -> currency B using a single table of USD exchange rates instead of storing every `N×N` pair rate. | Exchanging Euros into US Dollars first, then Dollars into Yen, so you only need USD exchange rates. | `dashboard/lakehouse/currency.py:97-112` (`convert_amount`) |

---

**STOPPED AT STAGE 5:** Reply **`next`** to proceed to **Stage 6: Design Decisions & Better Alternatives** (reviewing every `[From commits/docs]` vs `[Inferred]` architectural decision and trade-off).
