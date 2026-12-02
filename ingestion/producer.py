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
