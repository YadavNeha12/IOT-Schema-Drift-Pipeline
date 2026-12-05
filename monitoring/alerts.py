"""
alerts.py - raises ALERTS when something needs human attention.

An alert is different from a normal log line: it means "someone should look at this now".
We raise alerts for:
    - a new schema version appears            (WARNING)
    - a BREAKING schema change appears        (CRITICAL)  e.g. required fields renamed / removed
    - too many records rejected in a batch    (WARNING)   data-quality failure
    - the database cannot be reached          (CRITICAL)

Every alert is printed on the screen and written to logs/alerts.log.
In a real company you would add one more line inside send_alert() to also send an
e-mail or a Slack message. We keep it simple for this project.
"""
from monitoring.logger_setup import get_alert_logger

alert_logger = get_alert_logger()


def send_alert(severity, title, details):
    """severity is "WARNING" or "CRITICAL"."""
    message = f"ALERT [{severity}] {title} - {details}"
    if severity == "CRITICAL":
        alert_logger.error(message)
    else:
        alert_logger.warning(message)
