"""
logger_setup.py - creates the log files used for monitoring.

We use Python's built-in "logging" module. Each kind of event goes to its own file
inside the logs/ folder, so it is easy to show them separately in the viva:

    pipeline.log        -> normal pipeline activity (batches saved, start/stop)
    schema_changes.log  -> new fields, missing fields, type changes, new schema versions
    invalid_records.log -> records rejected by validation
    data_quality.log    -> batch quality summary (how many valid / rejected)
    errors.log          -> real errors (database down, unexpected exceptions)
    alerts.log          -> ALERTS that a human should look at (see monitoring/alerts.py)
"""
import logging
import os
import config

LOG_FORMAT = "%(asctime)s | %(levelname)-8s | %(message)s"


def _create_logger(name, file_name, show_on_screen):
    """Create (or reuse) a logger that writes to logs/<file_name>."""
    logger = logging.getLogger(name)

    # If this logger was already set up, do not add handlers again
    # (otherwise every message would be printed twice).
    if logger.handlers:
        return logger

    logger.setLevel(logging.INFO)
    logger.propagate = False  # do not pass messages to the root logger

    os.makedirs(config.LOG_DIR, exist_ok=True)
    formatter = logging.Formatter(LOG_FORMAT)

    # Handler 1: write to a file
    file_handler = logging.FileHandler(os.path.join(config.LOG_DIR, file_name), encoding="utf-8")
    file_handler.setFormatter(formatter)
    logger.addHandler(file_handler)

    # Handler 2 (optional): also print on the screen
    if show_on_screen:
        screen_handler = logging.StreamHandler()
        screen_handler.setFormatter(formatter)
        logger.addHandler(screen_handler)

    return logger


def get_pipeline_logger():
    return _create_logger("pipeline", "pipeline.log", show_on_screen=True)


def get_schema_logger():
    return _create_logger("schema", "schema_changes.log", show_on_screen=True)


def get_invalid_logger():
    return _create_logger("invalid", "invalid_records.log", show_on_screen=False)


def get_quality_logger():
    return _create_logger("quality", "data_quality.log", show_on_screen=True)


def get_alert_logger():
    return _create_logger("alerts", "alerts.log", show_on_screen=True)


def get_error_logger():
    return _create_logger("errors", "errors.log", show_on_screen=True)
