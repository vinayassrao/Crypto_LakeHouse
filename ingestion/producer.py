import json
import logging
import sys
import time
from pathlib import Path

import websocket
from kafka import KafkaProducer

sys.path.append(str(Path(__file__).resolve().parent))
from settings import BOOTSTRAP_SERVERS, PAIRS, TOPIC, WS_URL

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)
logger = logging.getLogger(__name__)


class SequenceTracker:
    """Tracks per-product Coinbase WebSocket sequence numbers to detect gaps."""

    def __init__(self) -> None:
        """Initialize an empty per-product sequence watermark map."""
        self._last_sequence: dict[str, int] = {}

    def observe(self, product_id: str, seq: int | None) -> int:
        """Record sequence number and return gap size (0 if sequential/first, <0 if out-of-order)."""
        if not isinstance(seq, int):
            return 0
        prev = self._last_sequence.get(product_id)
        self._last_sequence[product_id] = max(prev, seq) if prev is not None else seq
        if prev is None:
            return 0
        return seq - prev - 1


def create_producer() -> KafkaProducer:
    """Create a KafkaProducer serialized as UTF-8 JSON."""
    return KafkaProducer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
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
        logger.warning("Out-of-order/duplicate sequence for %s (seq=%s)", product_id, data.get("sequence"))
    elif gap > 0:
        logger.warning("Sequence gap of %s for %s (seq=%s)", gap, product_id, data.get("sequence"))

    producer.send(topic, data)
    logger.info("Published %s @ %s (size=%s)", product_id, data["price"], data["size"])
    return True


def main() -> None:
    """Run the reconnecting Coinbase WebSocket-to-Kafka trade producer."""
    producer = create_producer()
    tracker = SequenceTracker()

    def on_open(ws):
        """Subscribe to Coinbase matches channel once the socket opens."""
        logger.info("WebSocket connected, subscribing to pairs: %s", PAIRS)
        ws.send(build_subscribe_payload(PAIRS))

    def on_message(ws, message):
        """Process each incoming WebSocket trade frame safely."""
        try:
            handle_trade_message(message, producer, tracker)
        except (json.JSONDecodeError, KeyError, TypeError) as exc:
            logger.warning("Skipping malformed WS frame: %s", exc)

    def on_error(ws, error):
        """Log WebSocket transport errors without terminating the reconnect loop."""
        logger.error("WebSocket error: %s", error)

    try:
        while True:
            ws = websocket.WebSocketApp(
                WS_URL,
                on_open=on_open,
                on_message=on_message,
                on_error=on_error,
            )
            ws.run_forever(ping_interval=20, ping_timeout=10)
            logger.warning("WebSocket closed, reconnecting in 5s...")
            time.sleep(5)
    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        logger.info("Producer stopped by user.")
