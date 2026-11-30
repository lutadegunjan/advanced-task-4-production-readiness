from datetime import datetime, timezone
from pathlib import Path
import sys
import unittest

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "airflow" / "production_readiness" / "src"
sys.path.insert(0, str(SRC))

from source_validation import validate_email_records, validate_coinbase_records


class SourceValidationTests(unittest.TestCase):

    def test_email_record_passes_contract(self):
        record = {
            "thread_id": "TEST-THREAD-1",
            "subject": "Test",
            "timestamp": "2026-11-29T10:00:00",
            "from": "sender@example.com",
            "to": "receiver@example.com",
            "body": "Test message",
        }
        report, valid = validate_email_records([record])
        self.assertEqual(report["quarantined_records"], 0)
        self.assertEqual(len(valid), 1)

    def test_coinbase_invalid_price_is_rejected(self):
        record = {
            "product_id": "BTC-USD",
            "event_timestamp": datetime.now(timezone.utc).isoformat(),
            "sequence_num": "test-001",
            "price": -1,
            "volume_24_h": 100,
        }
        report, valid = validate_coinbase_records([record])
        self.assertEqual(report["quarantined_records"], 1)
        self.assertEqual(len(valid), 0)


if __name__ == "__main__":
    unittest.main()
