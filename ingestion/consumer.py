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
