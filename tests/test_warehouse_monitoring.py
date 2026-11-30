import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "airflow" / "production_readiness" / "src"))

from warehouse_monitoring import evaluate_warehouse


class WarehouseMonitoringTests(unittest.TestCase):

    def test_healthy_warehouse_passes(self):
        snapshot = {
            "sources": {
                "email_threads": {
                    "quality_status": "PASS",
                    "freshness_minutes": 10,
                    "freshness_limit_minutes": 1440,
                    "bronze_count": 100,
                    "silver_count": 100,
                    "gold_input_count": 100,
                }
            }
        }
        report = evaluate_warehouse(snapshot)
        self.assertEqual(report["overall_status"], "PASS")
        self.assertEqual(report["alert_count"], 0)

    def test_broken_pipeline_generates_alerts(self):
        snapshot = {
            "sources": {
                "coinbase_ticker": {
                    "quality_status": "FAIL",
                    "freshness_minutes": 20,
                    "freshness_limit_minutes": 5,
                    "bronze_count": 100,
                    "silver_count": 80,
                    "gold_input_count": 75,
                }
            }
        }
        report = evaluate_warehouse(snapshot)
        self.assertEqual(report["overall_status"], "FAIL")
        self.assertGreaterEqual(report["alert_count"], 4)


if __name__ == "__main__":
    unittest.main()
