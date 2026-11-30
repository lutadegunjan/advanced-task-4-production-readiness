import sys
import unittest
from pathlib import Path

PROJECT = Path(__file__).resolve().parents[1]
PACKAGE_SRC = PROJECT / "airflow" / "production_readiness" / "src"
sys.path.insert(0, str(PACKAGE_SRC))

from baserow_ingestion import (
    normalize_baserow_row,
    validate_baserow_rows,
    to_clickhouse_rows,
)


class BaserowIngestionTests(unittest.TestCase):

    def setUp(self):
        self.valid_row = {
            "Order ID": "SPRINT-TEST-001",
            "Customer Name": "Test Customer",
            "Product": "Test Product",
            "Category": {"value": "Electronics"},
            "Quantity": "2",
            "Unit Price": "125.50",
            "Order Status": {"value": "Pending"},
            "Order Date": "2026-11-29",
        }

    def test_normalization(self):
        record = normalize_baserow_row(self.valid_row)
        self.assertEqual(record["category"], "Electronics")
        self.assertEqual(record["order_status"], "Pending")

    def test_valid_record_passes_and_converts(self):
        report, valid = validate_baserow_rows([self.valid_row])
        self.assertEqual(report["quarantined_records"], 0)
        self.assertEqual(len(valid), 1)
        converted = to_clickhouse_rows(valid)
        self.assertEqual(converted[0][4], 2)
        self.assertEqual(converted[0][5], 125.50)

    def test_invalid_record_is_quarantined(self):
        invalid = dict(self.valid_row)
        invalid["Order ID"] = "SPRINT-TEST-002"
        invalid["Quantity"] = "0"
        report, valid = validate_baserow_rows([invalid])
        self.assertEqual(report["quarantined_records"], 1)
        self.assertEqual(len(valid), 0)


if __name__ == "__main__":
    unittest.main()
