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
