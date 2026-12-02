from django.http import HttpResponse, JsonResponse
from django.shortcuts import render

from . import services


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
    """Resolve up to 5 comparison pairs, prioritizing major USD pairs when unspecified."""
    requested: list[str] = []
    for raw in request.GET.getlist("compare"):
        candidate = raw.strip().upper()
        if candidate in filtered_pairs and candidate not in requested:
            requested.append(candidate)
    if requested:
        return requested[:5]
    preferred = [p for p in ("BTC-USD", "ETH-USD", "SOL-USD") if p in filtered_pairs]
    for p in filtered_pairs:
        if len(preferred) >= 3:
            break
        if p not in preferred:
            preferred.append(p)
    if primary_pair in filtered_pairs and primary_pair not in preferred:
        preferred = [primary_pair, *preferred[:2]]
    return preferred[:3]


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


def _empty_live_snapshot(ctx: dict) -> dict:
    """Return an empty live snapshot structure when PostgreSQL is disconnected."""
    return {
        "pair": ctx["selected_pair"],
        "source": "unavailable",
        "effective_currency": ctx["effective_currency"],
        "currency_symbol": ctx["currency_symbol"],
        "raw_trades_total": None,
        "latest": None,
        "points": [],
    }


def overview_view(request):
    """Render the Overview tab with live price, market overview, and pipeline snapshot."""
    ctx = _base_context(request, "overview")
    pair = ctx["selected_pair"]
    curr = ctx["selected_currency"]
    fx_rates = ctx["fx_rates"]

    if ctx["status"]["db_connected"]:
        overview = services.get_multi_pair_overview(
            ctx["pairs"],
            display_currency=curr,
            fx_rates=fx_rates,
        )
        compare_perf = services.get_multi_pair_candle_performance(
            ctx["compare_pairs"], days=14, display_currency=curr, fx_rates=fx_rates
        )
        live_snapshot = services.get_live_stream_snapshot(
            pair, display_currency=curr, fx_rates=fx_rates
        )
        recon_alerts = services.get_reconciliation(None, limit=8)
    else:
        overview = []
        compare_perf = {}
        live_snapshot = _empty_live_snapshot(ctx)
        recon_alerts = []

    selected_row = next((r for r in overview if r["product_id"] == pair), None)
    latest_price = (
        live_snapshot["latest"]["price"]
        if live_snapshot.get("latest")
        else (selected_row["display_price"] if selected_row else None)
    )
    change_24h = selected_row["change_24h_pct"] if selected_row else None

    ctx.update(
        {
            "overview": overview,
            "compare_perf": compare_perf,
            "live_snapshot": live_snapshot,
            "recon_alerts": recon_alerts,
            "latest_price": latest_price,
            "change_24h": change_24h,
        }
    )
    return render(request, "lakehouse/overview.html", ctx)


def live_view(request):
    """Render the Live Stream tab with real-time price chart and recent trades."""
    ctx = _base_context(request, "live")
    pair = ctx["selected_pair"]
    curr = ctx["selected_currency"]
    fx_rates = ctx["fx_rates"]

    if ctx["status"]["db_connected"]:
        live_snapshot = services.get_live_stream_snapshot(
            pair, display_currency=curr, fx_rates=fx_rates
        )
        recent_trades = services.get_recent_trades(
            pair, limit=18, display_currency=curr, fx_rates=fx_rates
        )
        overview = services.get_multi_pair_overview(
            [pair], display_currency=curr, fx_rates=fx_rates
        )
        change_24h = overview[0]["change_24h_pct"] if overview else None
    else:
        live_snapshot = _empty_live_snapshot(ctx)
        recent_trades = []
        change_24h = None

    latest_price = (
        live_snapshot["latest"]["price"]
        if live_snapshot.get("latest")
        else (recent_trades[0]["price"] if recent_trades else None)
    )
    ctx.update(
        {
            "live_snapshot": live_snapshot,
            "recent_trades": recent_trades,
            "latest_price": latest_price,
            "change_24h": change_24h,
        }
    )
    return render(request, "lakehouse/live.html", ctx)


def analytics_view(request):
    """Render the Analytics & OHLC tab with candlestick, comparison, and ingest charts."""
    ctx = _base_context(request, "analytics")
    pair = ctx["selected_pair"]
    curr = ctx["selected_currency"]
    fx_rates = ctx["fx_rates"]

    zoom_map = {"1W": 7, "1M": 30, "1Y": 365, "ALL": 365}
    zoom = (request.GET.get("zoom") or "1M").upper()
    if zoom not in zoom_map:
        zoom = "1M"
    perf_days = _parse_int_param(request, "perf_days", default=30, minimum=7, maximum=90)
    if perf_days not in (7, 30, 90):
        perf_days = 30
    show_hourly = request.GET.get("hourly") == "1"

    if ctx["status"]["db_connected"]:
        candles = services.get_historical_candles(
            pair, days=zoom_map[zoom], display_currency=curr, fx_rates=fx_rates
        )
        hourly_ohlc = services.get_hourly_ohlc(
            pair, display_currency=curr, fx_rates=fx_rates
        )
        compare_perf = services.get_multi_pair_candle_performance(
            ctx["compare_pairs"], days=perf_days, display_currency=curr, fx_rates=fx_rates
        )
        reconciliation = services.get_reconciliation(pair, limit=30)
    else:
        candles, hourly_ohlc, compare_perf, reconciliation = [], [], {}, []

    recon_desc = list(reversed(reconciliation))
    avg_official = (
        sum(float(r["official_volume"] or 0) for r in recon_desc) / len(recon_desc)
        if recon_desc
        else 0.0
    )
    avg_stream = (
        sum(float(r["my_volume"] or 0) for r in recon_desc) / len(recon_desc)
        if recon_desc
        else 0.0
    )

    ctx.update(
        {
            "zoom": zoom,
            "perf_days": perf_days,
            "show_hourly": show_hourly,
            "candles": candles,
            "hourly_ohlc": hourly_ohlc,
            "compare_perf": compare_perf,
            "reconciliation_series": recon_desc,
            "avg_official": avg_official,
            "avg_stream": avg_stream,
        }
    )
    return render(request, "lakehouse/analytics.html", ctx)


def pipeline_view(request):
    """Render the Pipeline & QA tab with warehouse metrics, reconciliation, and API links."""
    ctx = _base_context(request, "pipeline")
    if ctx["status"]["db_connected"]:
        reconciliation = services.get_reconciliation(None, limit=25)
        recon_health = services.get_reconciliation_health()
    else:
        reconciliation = []
        recon_health = {
            "OK": 0,
            "DIVERGENT": 0,
            "NO_STREAM_DATA": 0,
            "TOTAL": 0,
            "streamed_total": 0,
            "ok_pct": 0.0,
            "overall_ok_pct": 0.0,
        }

    ctx.update(
        {
            "reconciliation": reconciliation,
            "recon_health": recon_health,
            "api_endpoints": [
                {"path": "/api/health/", "desc": "PostgreSQL & table counts"},
                {"path": f"/api/live/{ctx['query_suffix']}", "desc": "Real-time stream & spot tick"},
                {
                    "path": f"/api/overview/{ctx['query_suffix']}",
                    "desc": "Multi-currency market summary",
                },
                {"path": f"/api/ohlc/{ctx['query_suffix']}", "desc": "Hourly OHLC aggregates"},
                {
                    "path": f"/api/candles/{ctx['query_suffix']}",
                    "desc": "350-day historical OHLCV candles",
                },
                {
                    "path": f"/api/reconciliation/{ctx['query_suffix']}",
                    "desc": "Stream vs official candle diff",
                },
                {"path": "/metrics/", "desc": "Prometheus exposition metrics", "format": "PROM"},
            ],
        }
    )
    return render(request, "lakehouse/pipeline.html", ctx)


def health_api(request):
    """Return PostgreSQL connectivity and row counts across raw and mart tables."""
    status = services.get_pipeline_status()
    return JsonResponse(status, status=200 if status["db_connected"] else 503)


def pairs_api(request):
    """Return tracked trading pairs optionally filtered by quote currency."""
    all_pairs = services.get_pairs()
    quote_currencies = services.get_quote_currencies(all_pairs)
    quote = _selected_quote(request, quote_currencies)
    pairs = services.filter_pairs_by_quote(all_pairs, quote)
    return JsonResponse({"pairs": pairs, "quote": quote, "quote_currencies": quote_currencies})


def currencies_api(request):
    """Return supported display currencies, active quotes, and live Coinbase FX rates."""
    all_pairs = services.get_pairs()
    fx_rates, fx_live = services.get_fx_rates()
    return JsonResponse(
        {
            "display_currencies": services.DISPLAY_CURRENCIES,
            "quote_currencies": services.get_quote_currencies(all_pairs),
            "fx_base": "USD",
            "fx_live": fx_live,
            "fx_rates": fx_rates,
        }
    )


def overview_api(request):
    """Return multi-pair market overview summary with optional FX conversion."""
    all_pairs = services.get_pairs()
    quote = _selected_quote(request, services.get_quote_currencies(all_pairs))
    pairs = services.filter_pairs_by_quote(all_pairs, quote)
    display_currency, fx_rates, fx_live = _resolve_display_fx(request)
    return JsonResponse(
        {
            "quote": quote,
            "display_currency": display_currency,
            "fx_live": fx_live,
            "overview": services.get_multi_pair_overview(
                pairs, display_currency=display_currency, fx_rates=fx_rates
            ),
        }
    )


def ohlc_api(request):
    """Return streamed hourly OHLC aggregates for a trading pair."""
    pair = _selected_pair(request, services.get_pairs())
    display_currency, fx_rates, _ = _resolve_display_fx(request)
    return JsonResponse(
        {
            "pair": pair,
            "display_currency": display_currency,
            "ohlc": services.get_hourly_ohlc(
                pair, display_currency=display_currency, fx_rates=fx_rates
            ),
        }
    )


def candles_api(request):
    """Return daily historical OHLCV candles from analytics.stg_candles."""
    pair = _selected_pair(request, services.get_pairs())
    display_currency, fx_rates, _ = _resolve_display_fx(request)
    days = _parse_int_param(request, "days", default=350, minimum=1, maximum=365)
    return JsonResponse(
        {
            "pair": pair,
            "display_currency": display_currency,
            "days": days,
            "candles": services.get_historical_candles(
                pair, days=days, display_currency=display_currency, fx_rates=fx_rates
            ),
        }
    )


def performance_api(request):
    """Return normalized percentage performance series across comparison pairs."""
    all_pairs = services.get_pairs()
    quote = _selected_quote(request, services.get_quote_currencies(all_pairs))
    filtered_pairs = services.filter_pairs_by_quote(all_pairs, quote)
    pair = _selected_pair(request, filtered_pairs)
    compare_pairs = _selected_compare_pairs(request, filtered_pairs, pair)
    display_currency, fx_rates, _ = _resolve_display_fx(request)
    days = _parse_int_param(request, "days", default=30, minimum=1, maximum=365)
    return JsonResponse(
        {
            "days": days,
            "display_currency": display_currency,
            "performance": services.get_multi_pair_candle_performance(
                compare_pairs,
                days=days,
                display_currency=display_currency,
                fx_rates=fx_rates,
            ),
        }
    )


def reconciliation_api(request):
    """Return stream-vs-official daily candle reconciliation records for a pair."""
    pair = _selected_pair(request, services.get_pairs())
    return JsonResponse({"pair": pair, "reconciliation": services.get_reconciliation(pair)})


def daily_volume_api(request):
    """Return daily streamed volume and notional totals for a pair."""
    pair = _selected_pair(request, services.get_pairs())
    display_currency, fx_rates, _ = _resolve_display_fx(request)
    return JsonResponse(
        {
            "pair": pair,
            "display_currency": display_currency,
            "daily_volume": services.get_daily_volume(
                pair, display_currency=display_currency, fx_rates=fx_rates
            ),
        }
    )


def live_api(request):
    """Return the latest live trade/ticker snapshot and rolling stream points."""
    pair = _selected_pair(request, services.get_pairs())
    display_currency, fx_rates, _ = _resolve_display_fx(request)
    source_mode = (request.GET.get("source") or "auto").lower()
    if source_mode not in ("auto", "postgres", "coinbase"):
        source_mode = "auto"
    return JsonResponse(
        services.get_live_stream_snapshot(
            pair,
            display_currency=display_currency,
            fx_rates=fx_rates,
            source_mode=source_mode,
        )
    )


def metrics_view(request):
    """Expose Prometheus-compatible warehouse and reconciliation metrics."""
    return HttpResponse(
        services.get_prometheus_metrics(),
        content_type="text/plain; version=0.0.4; charset=utf-8",
    )
