"""
metrics.py - counts what the pipeline has done and checks data quality.
"""
from monitoring.alerts import send_alert
from monitoring.logger_setup import get_quality_logger

quality_logger = get_quality_logger()

# If more than this percentage of a batch is rejected, we write a WARNING
REJECTION_WARNING_PERCENT = 20


class PipelineStats:
    """Keeps running totals while the pipeline is running."""

    def __init__(self):
        self.total_received = 0
        self.total_valid = 0
        self.total_rejected = 0
        self.total_drift_records = 0   # records whose structure differed from version v1
        self.total_batches = 0

    def record_batch(self, received, valid, rejected, drift_records):
        """Update the totals after one micro-batch and write a data-quality log line."""
        self.total_batches += 1
        self.total_received += received
        self.total_valid += valid
        self.total_rejected += rejected
        self.total_drift_records += drift_records

        rejected_percent = (rejected / received * 100) if received else 0
        message = (
            f"Batch #{self.total_batches}: received={received}, valid={valid}, "
            f"rejected={rejected} ({rejected_percent:.0f}%), drifted_records={drift_records}"
        )
        if rejected_percent > REJECTION_WARNING_PERCENT:
            quality_logger.warning("DATA QUALITY ISSUE - " + message)
            send_alert("WARNING", "High rejection rate", message)
        else:
            quality_logger.info(message)

    def summary_text(self):
        """A short summary printed when the pipeline stops."""
        return (
            f"Batches={self.total_batches} | Received={self.total_received} | "
            f"Valid={self.total_valid} | Rejected={self.total_rejected} | "
            f"Drifted records={self.total_drift_records}"
        )
