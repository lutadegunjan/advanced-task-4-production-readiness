import unittest
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))
from production_checks import run_checks


class ProductionReadinessTests(unittest.TestCase):

    def test_baserow_valid_and_invalid_records(self):
        records = [
            {
                "order_id": "ORD-001", "customer_name": "A",
                "product": "Laptop", "category": "Electronics",
                "quantity": "2", "unit_price": "100",
                "order_status": "completed", "order_date": "2026-11-29"
            },
            {
                "order_id": "ORD-002", "customer_name": "",
                "product": "Phone", "category": "Electronics",
                "quantity": "-1", "unit_price": "50",
                "order_status": "completed", "order_date": "2026-11-29"
            }
        ]
        report = run_checks("baserow_orders", records)
        self.assertEqual(report["valid_records"], 1)
        self.assertEqual(report["quarantined_records"], 1)
        self.assertEqual(report["quality_status"], "FAIL")

    def test_coinbase_invalid_price(self):
        records = [{
            "product_id": "BTC-USD",
            "event_timestamp": "2026-11-29T10:00:00Z",
            "sequence_num": "1001",
            "price": "-10",
            "volume_24_h": "5"
        }]
        report = run_checks("coinbase_ticker", records)
        self.assertEqual(report["quarantined_records"], 1)

    def test_email_missing_required_field(self):
        report = run_checks("email_threads", [{"subject": "Missing ID"}])
        self.assertEqual(report["quarantined_records"], 1)

    def test_repeated_thread_id_is_not_duplicate(self):
        records = [
            {
                "thread_id": "THREAD-1",
                "subject": "Question",
                "timestamp": "2026-11-29T10:00:00Z",
                "from": "a@example.com",
                "to": "b@example.com",
                "body": "First email"
            },
            {
                "thread_id": "THREAD-1",
                "subject": "Re: Question",
                "timestamp": "2026-11-29T10:05:00Z",
                "from": "b@example.com",
                "to": "a@example.com",
                "body": "Reply"
            }
        ]
        report = run_checks("email_threads", records)
        self.assertEqual(report["valid_records"], 2)
        self.assertEqual(report["duplicate_records"], 0)

    def test_exact_duplicate_email_is_quarantined(self):
        record = {
            "thread_id": "THREAD-2",
            "subject": "Question",
            "timestamp": "2026-11-29T10:00:00Z",
            "from": "a@example.com",
            "to": "b@example.com",
            "body": "Same email"
        }
        report = run_checks("email_threads", [record, record])
        self.assertEqual(report["valid_records"], 1)
        self.assertEqual(report["quarantined_records"], 1)
        self.assertEqual(report["duplicate_records"], 1)

    def test_invalid_email_timestamp_is_quarantined(self):
        record = {
            "thread_id": "THREAD-3",
            "subject": "Question",
            "timestamp": "not-a-timestamp",
            "from": "a@example.com",
            "to": "b@example.com",
            "body": "Message"
        }
        report = run_checks("email_threads", [record])
        self.assertEqual(report["quarantined_records"], 1)


if __name__ == "__main__":
    unittest.main()
