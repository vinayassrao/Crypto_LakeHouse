from datetime import UTC, datetime
from unittest.mock import patch

from django.test import Client, RequestFactory, SimpleTestCase

from lakehouse import repository, services, views


class CurrencyHelpersTests(SimpleTestCase):
    """Unit tests for currency conversion, filtering, and live snapshot helpers."""

    def test_convert_amount_between_currencies(self):
        """Verify USD-pivot conversion across currencies and missing-rate handling."""
        rates = {"USD": 1.0, "EUR": 0.9, "INR": 90.0}
        self.assertEqual(services.convert_amount(100.0, "USD", "NATIVE", rates), 100.0)
        self.assertEqual(services.convert_amount(100.0, "EUR", "EUR", rates), 100.0)
        self.assertAlmostEqual(services.convert_amount(100.0, "USD", "EUR", rates), 90.0)
        self.assertAlmostEqual(services.convert_amount(90.0, "EUR", "INR", rates), 9000.0)
        self.assertIsNone(services.convert_amount(100.0, "USD", "XYZ", rates))
        self.assertIsNone(services.convert_amount(None, "USD", "EUR", rates))

    def test_quote_filtering(self):
        """Verify quote extraction, filtering, and empty-pair repository guards."""
        pairs = ["BTC-USD", "ETH-USD", "BTC-EUR", "BTC-GBP"]
        self.assertEqual(services.get_quote_currencies(pairs), ["USD", "EUR", "GBP"])
        self.assertEqual(services.filter_pairs_by_quote(pairs, "ALL"), pairs)
        self.assertEqual(services.filter_pairs_by_quote(pairs, "EUR"), ["BTC-EUR"])
        self.assertEqual(repository.get_multi_pair_hourly_ohlc_rows([]), {})
        self.assertEqual(repository.get_multi_pair_candle_rows([]), {})

    @patch("lakehouse.services._safe_count", return_value=10)
    @patch("lakehouse.services._get_raw_trade_points")
    @patch("lakehouse.services.get_live_coinbase_ticker")
    def test_live_stream_snapshot_postgres_vs_coinbase_fallback(
        self, mock_ticker, mock_raw_points, _mock_count
    ):
        """Verify Postgres fresh stream takes priority and falls back to Coinbase when stale."""
        mock_raw_points.return_value = [
            {
                "trade_id": 1,
                "side": "buy",
                "size": 0.25,
                "price": 60000.0,
                "notional_value": 15000.0,
                "event_time": datetime.now(UTC),
            }
        ]
        snap = services.get_live_stream_snapshot(
            "BTC-USD",
            display_currency="EUR",
            fx_rates={"USD": 1.0, "EUR": 0.9},
            source_mode="auto",
        )
        self.assertEqual(snap["source"], "postgres_stream")
        self.assertEqual(snap["effective_currency"], "EUR")
        self.assertAlmostEqual(snap["latest"]["price"], 54000.0)
        mock_ticker.assert_not_called()

        mock_raw_points.return_value = []
        mock_ticker.return_value = {
            "trade_id": 99,
            "price": 61000.0,
            "size": 0.1,
            "bid": 60999.0,
            "ask": 61001.0,
            "volume_24h": 12000.0,
            "event_time": "2026-11-26T02:00:00Z",
            "side": "ticker",
        }
        fallback = services.get_live_stream_snapshot(
            "BTC-USD",
            display_currency="INR",
            fx_rates={"USD": 1.0, "INR": 90.0},
            source_mode="auto",
        )
        self.assertEqual(fallback["source"], "coinbase_ticker")
        self.assertEqual(fallback["effective_currency"], "INR")
        self.assertAlmostEqual(fallback["latest"]["price"], 5490000.0)


class DashboardAndApiTests(SimpleTestCase):
    """Integration tests for HTML tab views and JSON API endpoints."""

    def setUp(self):
        """Create a Django test client for each test case."""
        self.client = Client()

    @patch("lakehouse.views.services.get_pipeline_status")
    @patch("lakehouse.views.services.get_pairs")
    @patch("lakehouse.views.services.get_fx_rates")
    @patch("lakehouse.views.services.get_multi_pair_overview")
    @patch("lakehouse.views.services.get_multi_pair_candle_performance")
    @patch("lakehouse.views.services.get_live_stream_snapshot")
    @patch("lakehouse.views.services.get_reconciliation")
    def test_overview_page_renders(
        self,
        mock_recon,
        mock_live,
        mock_perf,
        mock_overview,
        mock_fx,
        mock_pairs,
        mock_status,
    ):
        """Verify Overview renders formatted prices, sparklines, and removes old footer text."""
        mock_status.return_value = {
            "db_connected": True,
            "error": None,
            "counts": {
                "raw_trades": 3532,
                "raw_candles": 5250,
                "fact_trades": 3532,
                "reconciliation": 3150,
            },
        }
        mock_pairs.return_value = ["ADA-USD", "BTC-EUR", "BTC-USD"]
        mock_fx.return_value = ({"USD": 1.0, "EUR": 0.9, "INR": 90.0}, True)
        mock_overview.return_value = [
            {
                "product_id": "BTC-EUR",
                "base_currency": "BTC",
                "quote_currency": "EUR",
                "display_currency": "INR",
                "currency_symbol": "₹",
                "display_price": 8142350.25,
                "change_24h_pct": 2.44,
                "sparkline": [8000000.0, 8142350.25],
                "stream_volume": 1.25,
                "trade_count": 40,
                "recon_status": "OK",
            }
        ]
        mock_perf.return_value = {
            "BTC-EUR": [{"day": "2026-12-01", "close": 8142350.25, "pct_change": 2.44}]
        }
        mock_live.return_value = {
            "pair": "BTC-EUR",
            "source": "coinbase_ticker",
            "effective_currency": "INR",
            "currency_symbol": "₹",
            "raw_trades_total": 3532,
            "latest": {"price": 8142350.25, "event_time": "2026-12-02T09:00:00Z"},
            "points": [],
        }
        mock_recon.return_value = [{"product_id": "BTC-EUR", "status": "OK"}]

        response = self.client.get("/?quote=EUR&pair=btc-eur&currency=INR")
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Crypto Lakehouse")
        self.assertContains(response, "Multi-Currency Market Overview")
        self.assertContains(response, "8,142,350.25")
        self.assertNotContains(response, "Not financial advice.")

    @patch("lakehouse.views.services.get_pipeline_status")
    @patch("lakehouse.views.services.get_pairs")
    @patch("lakehouse.views.services.get_fx_rates")
    @patch("lakehouse.views.services.get_live_stream_snapshot")
    @patch("lakehouse.views.services.get_recent_trades")
    @patch("lakehouse.views.services.get_multi_pair_overview")
    @patch("lakehouse.views.services.get_historical_candles")
    @patch("lakehouse.views.services.get_hourly_ohlc")
    @patch("lakehouse.views.services.get_multi_pair_candle_performance")
    @patch("lakehouse.views.services.get_reconciliation")
    @patch("lakehouse.views.services.get_reconciliation_health")
    def test_live_analytics_and_pipeline_pages(
        self,
        mock_health,
        mock_recon,
        mock_perf,
        mock_hourly,
        mock_candles,
        mock_overview,
        mock_trades,
        mock_live,
        mock_fx,
        mock_pairs,
        mock_status,
    ):
        """Verify Live Stream, Analytics & OHLC, and Pipeline & QA tabs render cleanly."""
        mock_status.return_value = {
            "db_connected": True,
            "error": None,
            "counts": {
                "raw_trades": 3532,
                "raw_candles": 5250,
                "fact_trades": 3532,
                "reconciliation": 3150,
            },
        }
        mock_pairs.return_value = ["BTC-USD", "ETH-USD"]
        mock_fx.return_value = ({"USD": 1.0}, True)
        mock_live.return_value = {
            "pair": "BTC-USD",
            "source": "coinbase_ticker",
            "effective_currency": "USD",
            "currency_symbol": "$",
            "raw_trades_total": 3532,
            "latest": {"price": 60000.0, "event_time": "2026-12-02T09:00:00Z"},
            "points": [],
        }
        mock_trades.return_value = [
            {
                "trade_id": 1001,
                "side": "buy",
                "size": 0.1,
                "price": 60000.0,
                "notional_value": 6000.0,
                "event_time": "2026-12-02T09:00:00+00:00",
            }
        ]
        mock_overview.return_value = [{"product_id": "BTC-USD", "change_24h_pct": 1.5}]
        mock_candles.return_value = [
            {
                "day": "2026-12-01",
                "open": 59000.0,
                "high": 61000.0,
                "low": 58500.0,
                "close": 60000.0,
                "volume": 1200.0,
            }
        ]
        mock_hourly.return_value = []
        mock_perf.return_value = {"BTC-USD": [{"day": "2026-12-01", "pct_change": 1.5}]}
        mock_recon.return_value = [
            {
                "product_id": "BTC-USD",
                "day": "2026-12-01",
                "my_volume": 22.0,
                "official_volume": 1200.0,
                "volume_gap": 1178.0,
                "diff_pct": -98.17,
                "status": "DIVERGENT",
            }
        ]
        mock_health.return_value = {
            "OK": 9,
            "DIVERGENT": 1,
            "NO_STREAM_DATA": 20,
            "TOTAL": 30,
            "streamed_total": 10,
            "ok_pct": 90.0,
            "overall_ok_pct": 30.0,
        }

        live_resp = self.client.get("/live/?pair=BTC-USD")
        self.assertEqual(live_resp.status_code, 200)
        self.assertContains(live_resp, "BTC-USD Real-Time Stream")

        analytics_resp = self.client.get("/analytics/?pair=BTC-USD&zoom=1M&perf_days=invalid")
        self.assertEqual(analytics_resp.status_code, 200)
        self.assertContains(analytics_resp, "BTC-USD 350-Day Historical Candles")

        pipeline_resp = self.client.get("/pipeline/")
        self.assertEqual(pipeline_resp.status_code, 200)
        self.assertContains(pipeline_resp, "90.0% OK")
        self.assertContains(pipeline_resp, "Open Django Admin")

    @patch("lakehouse.views.services.get_pipeline_status")
    def test_dashboard_handles_disconnected_db(self, mock_status):
        """Verify disconnected PostgreSQL shows a friendly banner instead of HTTP 500."""
        mock_status.return_value = {
            "db_connected": False,
            "error": "connection refused",
            "counts": {
                "raw_trades": None,
                "raw_candles": None,
                "fact_trades": None,
                "reconciliation": None,
            },
        }
        response = self.client.get("/")
        self.assertEqual(response.status_code, 200)
        self.assertContains(response, "Warehouse Postgres is not reachable")

    @patch("lakehouse.views.services.get_pipeline_status")
    def test_health_api_status_codes(self, mock_status):
        """Verify /api/health/ returns 200 when connected and 503 when disconnected."""
        mock_status.return_value = {"db_connected": True, "error": None, "counts": {}}
        ok_resp = self.client.get("/api/health/")
        self.assertEqual(ok_resp.status_code, 200)
        self.assertEqual(ok_resp.json()["db_connected"], True)

        mock_status.return_value = {"db_connected": False, "error": "down", "counts": {}}
        err_resp = self.client.get("/api/health/")
        self.assertEqual(err_resp.status_code, 503)

    @patch("lakehouse.views.services.get_pairs")
    @patch("lakehouse.views.services.get_fx_rates")
    @patch("lakehouse.views.services.get_multi_pair_overview")
    @patch("lakehouse.views.services.get_hourly_ohlc")
    @patch("lakehouse.views.services.get_historical_candles")
    @patch("lakehouse.views.services.get_multi_pair_candle_performance")
    @patch("lakehouse.views.services.get_reconciliation")
    @patch("lakehouse.views.services.get_daily_volume")
    @patch("lakehouse.views.services.get_live_stream_snapshot")
    def test_json_endpoints(
        self,
        mock_live,
        mock_vol,
        mock_recon,
        mock_perf,
        mock_candles,
        mock_ohlc,
        mock_overview,
        mock_fx,
        mock_pairs,
    ):
        """Verify all JSON API routes return expected payload shapes and handle bad ints."""
        mock_pairs.return_value = ["BTC-USD", "ETH-USD", "BTC-EUR"]
        mock_fx.return_value = ({"USD": 1.0, "EUR": 0.9}, True)
        mock_overview.return_value = [{"product_id": "BTC-EUR", "display_currency": "EUR"}]
        mock_ohlc.return_value = [{"hour": "2026-11-25T08:00:00+00:00", "close": 3000.0}]
        mock_candles.return_value = [{"day": "2026-11-25", "close": 60000.0}]
        mock_perf.return_value = {"BTC-USD": [{"day": "2026-11-25", "pct_change": 1.2}]}
        mock_recon.return_value = [{"day": "2026-11-25", "status": "OK"}]
        mock_vol.return_value = [{"trade_date": "2026-11-25", "total_volume": 10.0}]
        mock_live.return_value = {
            "pair": "BTC-USD",
            "source": "coinbase_ticker",
            "effective_currency": "EUR",
            "currency_symbol": "€",
            "latest": {"price": 55000.0},
            "points": [],
        }

        pairs_json = self.client.get("/api/pairs/?quote=EUR").json()
        self.assertEqual(pairs_json["pairs"], ["BTC-EUR"])
        self.assertEqual(pairs_json["quote_currencies"], ["USD", "EUR"])

        currencies_json = self.client.get("/api/currencies/").json()
        self.assertTrue(currencies_json["fx_live"])
        self.assertIn("INR", currencies_json["display_currencies"])

        overview_json = self.client.get("/api/overview/?quote=EUR&currency=EUR").json()
        self.assertEqual(overview_json["overview"][0]["product_id"], "BTC-EUR")

        ohlc_json = self.client.get("/api/ohlc/?pair=ETH-USD&currency=EUR").json()
        self.assertEqual(ohlc_json["pair"], "ETH-USD")
        self.assertEqual(ohlc_json["display_currency"], "EUR")
        self.assertEqual(ohlc_json["ohlc"][0]["close"], 3000.0)

        candles_json = self.client.get("/api/candles/?pair=BTC-USD&days=bad").json()
        self.assertEqual(candles_json["days"], 350)
        self.assertEqual(candles_json["candles"][0]["close"], 60000.0)

        perf_json = self.client.get("/api/performance/?pair=BTC-USD&days=7").json()
        self.assertEqual(perf_json["performance"]["BTC-USD"][0]["pct_change"], 1.2)

        recon_json = self.client.get("/api/reconciliation/?pair=ETH-USD").json()
        self.assertEqual(recon_json["reconciliation"][0]["status"], "OK")

        vol_json = self.client.get("/api/daily-volume/?pair=ETH-USD").json()
        self.assertEqual(vol_json["daily_volume"][0]["total_volume"], 10.0)

        live_json = self.client.get("/api/live/?pair=BTC-USD&currency=EUR&source=coinbase").json()
        self.assertEqual(live_json["source"], "coinbase_ticker")
        self.assertEqual(live_json["latest"]["price"], 55000.0)

    @patch("lakehouse.services.get_reconciliation_health")
    @patch("lakehouse.services.get_pipeline_status")
    def test_prometheus_metrics_endpoint(self, mock_status, mock_health):
        """Verify /metrics/ emits Prometheus text format for both up and down DB states."""
        mock_status.return_value = {
            "db_connected": True,
            "error": None,
            "counts": {
                "raw_trades": 3500,
                "raw_candles": 5250,
                "fact_trades": 3500,
                "reconciliation": 3150,
            },
        }
        mock_health.return_value = {
            "OK": 8,
            "DIVERGENT": 2,
            "NO_STREAM_DATA": 90,
            "TOTAL": 100,
            "streamed_total": 10,
            "ok_pct": 80.0,
            "overall_ok_pct": 8.0,
        }
        resp = self.client.get("/metrics/")
        self.assertEqual(resp.status_code, 200)
        self.assertIn("text/plain", resp["Content-Type"])
        self.assertContains(resp, "lakehouse_db_up 1")
        self.assertContains(resp, "lakehouse_raw_trades_total 3500")
        self.assertContains(resp, "lakehouse_reconciliation_ok_ratio 0.8000")

        mock_status.return_value = {
            "db_connected": False,
            "error": "down",
            "counts": {
                "raw_trades": None,
                "raw_candles": None,
                "fact_trades": None,
                "reconciliation": None,
            },
        }
        down_resp = self.client.get("/metrics/")
        self.assertEqual(down_resp.status_code, 200)
        self.assertContains(down_resp, "lakehouse_db_up 0")

    def test_selected_compare_pairs_leads_with_primary_pair(self):
        """Verify selected Base Asset leads the comparison list ahead of major benchmarks."""
        rf = RequestFactory()
        pairs = ["ADA-USD", "BTC-EUR", "BTC-USD", "ETH-USD", "SOL-USD"]
        self.assertEqual(
            views._selected_compare_pairs(rf.get("/"), pairs, "ETH-USD"),
            ["ETH-USD", "BTC-USD", "SOL-USD"],
        )
        self.assertEqual(
            views._selected_compare_pairs(rf.get("/"), pairs, "ADA-USD"),
            ["ADA-USD", "BTC-USD", "ETH-USD"],
        )
        self.assertEqual(
            views._selected_compare_pairs(rf.get("/?compare=SOL-USD&compare=ADA-USD"), pairs, "BTC-USD"),
            ["SOL-USD", "ADA-USD"],
        )
        self.assertEqual(
            views._selected_compare_pairs(rf.get("/"), ["BTC-EUR", "ETH-EUR"], "ETH-EUR"),
            ["ETH-EUR", "BTC-EUR"],
        )
