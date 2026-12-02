from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from . import currency, market_feed, repository
from .currency import (
    CURRENCY_SYMBOLS,
    DEFAULT_PAIRS,
    DISPLAY_CURRENCIES,
    convert_amount,
    currency_symbol,
    filter_pairs_by_quote,
    get_fx_rates,
    get_quote_currencies,
    pair_base_currency,
    pair_quote_currency,
    resolve_effective_currency,
)
from .repository import get_pairs, get_pipeline_status

__all__ = [
    "CURRENCY_SYMBOLS",
    "DEFAULT_PAIRS",
    "DISPLAY_CURRENCIES",
    "convert_amount",
    "currency_symbol",
    "filter_pairs_by_quote",
    "get_daily_volume",
    "get_fx_rates",
    "get_historical_candles",
    "get_hourly_ohlc",
    "get_live_coinbase_ticker",
    "get_live_stream_snapshot",
    "get_multi_pair_candle_performance",
    "get_multi_pair_overview",
    "get_multi_pair_series",
    "get_pairs",
    "get_pipeline_status",
    "get_prometheus_metrics",
    "get_quote_currencies",
    "get_recent_trades",
    "get_reconciliation",
    "get_reconciliation_health",
    "pair_base_currency",
    "pair_quote_currency",
    "resolve_effective_currency",
]


def _safe_count(qualified_table: str) -> int | None:
    """Delegate table row counting to the warehouse repository."""
    return repository.safe_count(qualified_table)


def _get_raw_trade_points(pair: str, limit: int = 60) -> list[dict[str, Any]]:
    """Delegate raw trade stream retrieval to the warehouse repository."""
    return repository.get_raw_trade_points(pair, limit=limit)


def get_live_coinbase_ticker(pair: str) -> dict[str, Any] | None:
    """Delegate live Coinbase Exchange spot ticker lookup to the market feed client."""
    return market_feed.get_live_coinbase_ticker(pair)


def _serialize_iso(value: Any) -> str | None:
    """Convert a date/datetime value into an ISO-8601 string."""
    if value is None:
        return None
    return value.isoformat() if hasattr(value, "isoformat") else str(value)


def _convert_ohlc_rows(
    rows: list[dict[str, Any]],
    from_curr: str,
    display_currency: str,
    rates: dict[str, float],
) -> list[dict[str, Any]]:
    """Serialize timestamps and convert OHLC price fields into the display currency."""
    for row in rows:
        row["hour"] = _serialize_iso(row.get("hour"))
        for field in ("open", "high", "low", "close"):
            converted = convert_amount(row.get(field), from_curr, display_currency, rates)
            if converted is not None:
                row[field] = converted
    return rows


def get_hourly_ohlc(
    pair: str,
    display_currency: str = "NATIVE",
    fx_rates: dict[str, float] | None = None,
) -> list[dict[str, Any]]:
    """Fetch and currency-convert hourly OHLC aggregates for a trading pair."""
    rows = repository.get_hourly_ohlc_rows(pair)
    return _convert_ohlc_rows(
        rows, pair_quote_currency(pair), display_currency, fx_rates or {"USD": 1.0}
    )


def get_daily_volume(
    pair: str,
    display_currency: str = "NATIVE",
    fx_rates: dict[str, float] | None = None,
) -> list[dict[str, Any]]:
    """Fetch and currency-convert daily streamed trade volumes for a trading pair."""
    from_curr = pair_quote_currency(pair)
    rates = fx_rates or {"USD": 1.0}
    rows = repository.get_daily_volume_rows(pair)
    for row in rows:
        row["trade_date"] = _serialize_iso(row.get("trade_date"))
        converted = convert_amount(row.get("total_value_usd"), from_curr, display_currency, rates)
        row["display_notional"] = converted if converted is not None else row.get("total_value_usd")
    return rows


def get_reconciliation(pair: str | None = None, limit: int = 30) -> list[dict[str, Any]]:
    """Fetch daily stream-vs-candle reconciliation rows with percentage divergence."""
    rows = repository.get_reconciliation_rows(pair, limit=limit)
    for row in rows:
        row["day"] = _serialize_iso(row.get("day"))
        my_vol = row.get("my_volume")
        off_vol = row.get("official_volume")
        if my_vol is not None and off_vol:
            row["diff_pct"] = ((float(my_vol) - float(off_vol)) / float(off_vol)) * 100.0
        else:
            row["diff_pct"] = None
    return rows


def get_reconciliation_health() -> dict[str, Any]:
    """Compute summary status counts and OK percentage across reconciliation records."""
    counts = repository.get_reconciliation_health_counts()
    streamed_total = counts["OK"] + counts["DIVERGENT"]
    ok_pct = (counts["OK"] / streamed_total * 100.0) if streamed_total > 0 else 0.0
    overall_ok_pct = (counts["OK"] / counts["TOTAL"] * 100.0) if counts["TOTAL"] > 0 else 0.0
    return {
        **counts,
        "streamed_total": streamed_total,
        "ok_pct": round(ok_pct, 1),
        "overall_ok_pct": round(overall_ok_pct, 1),
    }


def get_historical_candles(
    pair: str,
    days: int = 350,
    display_currency: str = "NATIVE",
    fx_rates: dict[str, float] | None = None,
) -> list[dict[str, Any]]:
    """Fetch and currency-convert daily historical OHLCV candles from analytics.stg_candles."""
    from_curr = pair_quote_currency(pair)
    rates = fx_rates or {"USD": 1.0}
    rows = repository.get_candle_rows(pair, limit=days)
    for row in rows:
        row["day"] = _serialize_iso(row.get("day"))
        for field in ("open", "high", "low", "close"):
            converted = convert_amount(row.get(field), from_curr, display_currency, rates)
            if converted is not None:
                row[field] = converted
    return rows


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


def get_recent_trades(
    pair: str,
    limit: int = 15,
    display_currency: str = "NATIVE",
    fx_rates: dict[str, float] | None = None,
) -> list[dict[str, Any]]:
    """Fetch recent trades for a pair with prices converted into the display currency."""
    from_curr = pair_quote_currency(pair)
    rates = fx_rates or {"USD": 1.0}
    rows = repository.get_recent_trade_rows(pair, limit=limit)
    for row in rows:
        row["event_time"] = _serialize_iso(row.get("event_time"))
        price_conv = convert_amount(row.get("price"), from_curr, display_currency, rates)
        notional_conv = convert_amount(
            row.get("notional_value"), from_curr, display_currency, rates
        )
        if price_conv is not None:
            row["price"] = price_conv
        if notional_conv is not None:
            row["notional_value"] = notional_conv
    return rows


def get_multi_pair_overview(
    pairs: list[str],
    display_currency: str = "NATIVE",
    fx_rates: dict[str, float] | None = None,
) -> list[dict[str, Any]]:
    """Return latest price, 24h change, sparkline, volume, and recon status across pairs."""
    rates = fx_rates or {"USD": 1.0}
    latest_prices, stream_volumes, trade_counts, recon_statuses = repository.get_overview_aggregates()
    spark_candles = repository.get_multi_pair_candle_rows(pairs, limit_days=14)

    overview = []
    for pair in pairs:
        native_quote = pair_quote_currency(pair)
        raw_price = latest_prices.get(pair)
        target_currency = resolve_effective_currency(native_quote, display_currency, rates)
        converted = convert_amount(raw_price, native_quote, target_currency, rates)

        candles = spark_candles.get(pair, [])
        sparkline = []
        for c in candles:
            c_conv = convert_amount(c.get("close"), native_quote, target_currency, rates)
            sparkline.append(round(c_conv if c_conv is not None else float(c["close"]), 4))

        change_24h_pct: float | None = None
        if len(candles) >= 2 and float(candles[-2]["close"]) > 0:
            prev_c = float(candles[-2]["close"])
            curr_c = float(candles[-1]["close"])
            change_24h_pct = round(((curr_c - prev_c) / prev_c) * 100.0, 2)

        overview.append(
            {
                "product_id": pair,
                "base_currency": pair_base_currency(pair),
                "quote_currency": native_quote,
                "display_currency": target_currency,
                "currency_symbol": currency.currency_symbol(target_currency),
                "display_price": converted if converted is not None else raw_price,
                "change_24h_pct": change_24h_pct,
                "sparkline": sparkline,
                "stream_volume": stream_volumes.get(pair),
                "trade_count": trade_counts.get(pair, 0),
                "recon_status": recon_statuses.get(pair, "PENDING"),
            }
        )
    return overview


def get_multi_pair_series(
    selected_pairs: list[str],
    display_currency: str = "NATIVE",
    fx_rates: dict[str, float] | None = None,
) -> dict[str, list[dict[str, Any]]]:
    """Return hourly close series keyed by pair using a single batched SQL query."""
    rates = fx_rates or {"USD": 1.0}
    grouped = repository.get_multi_pair_hourly_ohlc_rows(selected_pairs)
    return {
        pair: _convert_ohlc_rows(rows, pair_quote_currency(pair), display_currency, rates)
        for pair, rows in grouped.items()
    }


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
