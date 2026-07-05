"""Structured JSON logging (requirement 10).

One place configures structlog so every process — spider, transform, Dagster
asset — emits the same machine-parseable JSON to stdout. Timestamps and levels
are added automatically; call sites just pass event + key/values.
"""

from __future__ import annotations

import logging
import sys

import structlog


def configure_logging(level: str = "INFO") -> None:
    """Configure structlog to render JSON lines to stdout.

    Idempotent: safe to call from every entrypoint.
    """
    logging.basicConfig(format="%(message)s", stream=sys.stdout, level=level)
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso"),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            structlog.processors.JSONRenderer(),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(
            getattr(logging, level.upper(), logging.INFO)
        ),
        logger_factory=structlog.PrintLoggerFactory(),
        cache_logger_on_first_use=True,
    )


def get_logger(name: str = "wrc"):
    """Return a bound structlog logger."""
    return structlog.get_logger(name)
