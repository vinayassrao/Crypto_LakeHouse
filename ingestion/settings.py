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
