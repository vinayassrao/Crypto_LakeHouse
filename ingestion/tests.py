import json
import sys
import unittest
from pathlib import Path
from unittest.mock import MagicMock

sys.path.insert(0, str(Path(__file__).resolve().parent))
import consumer
import producer
import settings


class IngestionUnitTests(unittest.TestCase):
    """Unit tests for ingestion settings, producer handlers, and consumer coercion."""

    def test_parse_pairs_deduplicates_and_normalizes(self):
        """Verify pair CSV parsing normalizes casing and drops duplicates/blanks."""
        self.assertEqual(
            settings.parse_pairs(" btc-usd, ETH-USD, btc-usd , "),
            ["BTC-USD", "ETH-USD"],
        )

    def test_sequence_tracker_detects_gaps_and_duplicates(self):
        """Verify SequenceTracker reports sequential, gapped, and out-of-order sequences."""
        tracker = producer.SequenceTracker()
        self.assertEqual(tracker.observe("BTC-USD", 100), 0)
        self.assertEqual(tracker.observe("BTC-USD", 101), 0)
        self.assertEqual(tracker.observe("BTC-USD", 105), 3)
        self.assertLess(tracker.observe("BTC-USD", 104), 0)

    def test_handle_trade_message_filters_non_match(self):
        """Verify only match events are published to Kafka."""
        mock_producer = MagicMock()
        tracker = producer.SequenceTracker()
        self.assertFalse(
            producer.handle_trade_message(
                json.dumps({"type": "subscriptions"}), mock_producer, tracker
            )
        )
        mock_producer.send.assert_not_called()

        msg = json.dumps(
            {
                "type": "match",
                "trade_id": 1,
                "sequence": 10,
                "product_id": "BTC-USD",
                "side": "buy",
                "size": "0.1",
                "price": "60000",
                "time": "2026-11-26T00:00:00Z",
            }
        )
        self.assertTrue(producer.handle_trade_message(msg, mock_producer, tracker))
        mock_producer.send.assert_called_once()

    def test_parse_trade_record_coerces_types(self):
        """Verify raw JSON trade payload fields are coerced for SQL insertion."""
        row = consumer.parse_trade_record(
            {
                "trade_id": "42",
                "sequence": "99",
                "product_id": "ETH-USD",
                "side": "sell",
                "size": "1.5",
                "price": "2000.25",
                "time": "2026-11-26T00:00:00Z",
            }
        )
        self.assertEqual(row[0], 42)
        self.assertEqual(row[1], 99)
        self.assertEqual(row[2], "ETH-USD")
        self.assertAlmostEqual(row[4], 1.5)
        self.assertAlmostEqual(row[5], 2000.25)

    def test_build_pair_groups_supports_single_and_per_pair_modes(self):
        """Verify producer groups all pairs together or isolates one pair per worker."""
        pairs = ["BTC-USD", "ETH-USD"]
        self.assertEqual(producer.build_pair_groups(pairs, "single"), [["BTC-USD", "ETH-USD"]])
        self.assertEqual(producer.build_pair_groups(pairs, "per_pair"), [["BTC-USD"], ["ETH-USD"]])
        self.assertEqual(producer.build_pair_groups([], "per_pair"), [])

    def test_airflow_alerting_payload(self):
        """Verify Airflow failure callback formats DAG and task identifiers cleanly."""
        dags_dir = str(Path(__file__).resolve().parent.parent / "airflow" / "dags")
        if dags_dir not in sys.path:
            sys.path.insert(0, dags_dir)
        import alerting

        fake_ti = MagicMock(dag_id="daily_candles", task_id="fetch_and_load_candles")
        payload = alerting.build_failure_payload(
            {"task_instance": fake_ti, "run_id": "manual__1", "exception": "timeout"}
        )
        self.assertIn("daily_candles", payload["text"])
        self.assertIn("fetch_and_load_candles", payload["text"])
        self.assertIn("timeout", payload["text"])


if __name__ == "__main__":
    unittest.main()
