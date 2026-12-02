from __future__ import annotations

from typing import Any

from django.db import DatabaseError, connection

from .currency import DEFAULT_PAIRS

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


def get_multi_pair_hourly_ohlc_rows(pairs: list[str]) -> dict[str, list[dict[str, Any]]]:
    """Fetch hourly OHLC rows for multiple pairs in a single SQL query."""
    grouped: dict[str, list[dict[str, Any]]] = {pair: [] for pair in pairs}
    if not pairs:
        return grouped
    placeholders = ", ".join(["%s"] * len(pairs))
    try:
        rows = fetch_dicts(
            f"""
            SELECT product_id, hour, open, high, low, close, volume, trade_count
            FROM analytics.agg_hourly_ohlc
            WHERE product_id IN ({placeholders})
            ORDER BY product_id, hour ASC
            """,
            tuple(pairs),
        )
        for row in rows:
            pid = row.pop("product_id", None)
            if pid in grouped:
                grouped[pid].append(row)
    except DatabaseError:
        pass
    return grouped


def get_daily_volume_rows(pair: str) -> list[dict[str, Any]]:
    """Fetch daily volume rows for a pair."""
    try:
        return fetch_dicts(
            """
            SELECT trade_date, total_volume, total_value_usd, trade_count
            FROM analytics.agg_daily_volume
            WHERE product_id = %s
            ORDER BY trade_date ASC
            """,
            (pair,),
        )
    except DatabaseError:
        return []


def get_candle_rows(pair: str, limit: int = 365) -> list[dict[str, Any]]:
    """Fetch daily historical OHLCV candles for a pair chronologically."""
    try:
        rows = fetch_dicts(
            """
            SELECT day, open, high, low, close, volume
            FROM analytics.stg_candles
            WHERE product_id = %s
            ORDER BY day DESC
            LIMIT %s
            """,
            (pair, limit),
        )
        rows.reverse()
        return rows
    except DatabaseError:
        return []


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


def get_reconciliation_rows(pair: str | None = None, limit: int = 30) -> list[dict[str, Any]]:
    """Fetch daily stream vs official candle reconciliation rows."""
    try:
        if pair:
            return fetch_dicts(
                """
                SELECT product_id, day, my_volume, official_volume, volume_gap, status
                FROM analytics.reconciliation
                WHERE product_id = %s
                ORDER BY day DESC
                LIMIT %s
                """,
                (pair, limit),
            )
        return fetch_dicts(
            """
            SELECT product_id, day, my_volume, official_volume, volume_gap, status
            FROM analytics.reconciliation
            ORDER BY day DESC, product_id ASC
            LIMIT %s
            """,
            (limit,),
        )
    except DatabaseError:
        return []


def get_reconciliation_health_counts() -> dict[str, int]:
    """Return status breakdown across analytics.reconciliation."""
    counts = {"OK": 0, "DIVERGENT": 0, "NO_STREAM_DATA": 0, "TOTAL": 0}
    try:
        rows = fetch_dicts(
            """
            SELECT status, COUNT(*) AS cnt
            FROM analytics.reconciliation
            GROUP BY status
            """
        )
        for row in rows:
            status = row.get("status")
            cnt = int(row.get("cnt") or 0)
            if status in counts:
                counts[status] = cnt
            counts["TOTAL"] += cnt
    except DatabaseError:
        pass
    return counts


def get_recent_trade_rows(pair: str, limit: int = 15) -> list[dict[str, Any]]:
    """Fetch recent trades for a pair from analytics.fact_trades."""
    try:
        return fetch_dicts(
            """
            SELECT trade_id, side, size, price, (size * price) AS notional_value, event_time
            FROM analytics.fact_trades
            WHERE product_id = %s
            ORDER BY event_time DESC
            LIMIT %s
            """,
            (pair, limit),
        )
    except DatabaseError:
        return []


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
    except DatabaseError:
        return []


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
