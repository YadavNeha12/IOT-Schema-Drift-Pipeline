"""Tests for alerts and data-quality monitoring."""
import os
import unittest

import config
from monitoring.alerts import send_alert
from monitoring.metrics import PipelineStats


def read_alert_log():
    with open(os.path.join(config.LOG_DIR, "alerts.log"), "r", encoding="utf-8") as file:
        return file.read()


class TestAlerts(unittest.TestCase):
    def test_alert_is_written_to_alert_log(self):
        send_alert("CRITICAL", "Unit test alert", "details here")
        self.assertIn("ALERT [CRITICAL] Unit test alert", read_alert_log())

    def test_high_rejection_rate_raises_alert(self):
        PipelineStats().record_batch(received=10, valid=5, rejected=5, drift_records=0)
        self.assertIn("High rejection rate", read_alert_log())

    def test_stats_totals(self):
        stats = PipelineStats()
        stats.record_batch(10, 9, 1, 2)
        stats.record_batch(10, 10, 0, 0)
        self.assertEqual((stats.total_received, stats.total_valid, stats.total_rejected), (20, 19, 1))


if __name__ == "__main__":
    unittest.main()
