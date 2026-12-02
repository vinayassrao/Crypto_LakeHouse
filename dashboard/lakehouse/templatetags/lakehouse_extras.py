from datetime import datetime

from django import template

register = template.Library()


def _format_iso_datetime(value, fmt: str, fallback: str) -> str:
    """Parse an ISO timestamp string and format it, returning a fallback slice on error."""
    if not value:
        return "—"
    text = str(value)
    try:
        return datetime.fromisoformat(text).strftime(fmt)
    except ValueError:
        return fallback


@register.filter
def fmt_price(value, symbol: str = "") -> str:
    """Format a numeric price with commas, currency symbol, and smart decimal precision."""
    if value is None or value == "":
        return "—"
    num = float(value)
    decimals = 4 if 0 < abs(num) < 10 else 2
    return f"{symbol}{num:,.{decimals}f}"


@register.filter
def fmt_int(value) -> str:
    """Format an integer count with comma thousands separators."""
    if value is None or value == "":
        return "—"
    return f"{int(value):,}"


@register.filter
def fmt_vol(value) -> str:
    """Format an asset volume quantity with adaptive decimal precision."""
    if value is None or value == "":
        return "—"
    num = float(value)
    decimals = 2 if abs(num) >= 100 else 4
    return f"{num:,.{decimals}f}"


@register.filter
def fmt_pct(value) -> str:
    """Format a percentage value with an explicit leading sign."""
    if value is None or value == "":
        return "—"
    num = float(value)
    sign = "+" if num > 0 else ""
    return f"{sign}{num:.2f}%"


@register.filter
def short_utc(value) -> str:
    """Format an ISO timestamp into a compact month-day hour:minute string."""
    return _format_iso_datetime(value, "%b %d, %H:%M", str(value)[:16])


@register.filter
def time_hms(value) -> str:
    """Format an ISO timestamp into HH:MM:SS time of day."""
    text = str(value) if value else ""
    return _format_iso_datetime(value, "%H:%M:%S", text[11:19] or text)
