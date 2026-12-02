from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import requests

_TICKER_SESSION = requests.Session()
_TICKER_SESSION.headers.update({"Accept": "application/json"})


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
    except (requests.RequestException, KeyError, ValueError, TypeError):
        return None
