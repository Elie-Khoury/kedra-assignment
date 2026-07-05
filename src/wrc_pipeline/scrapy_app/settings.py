"""Scrapy settings, derived from our env-driven :class:`Settings`.

WHY derive rather than hardcode: requirement "No hardcoded values". The politeness
and performance knobs the assignment cares about (concurrency, AutoThrottle,
retries, UA) all trace back to ``config.Settings`` and therefore to the
environment / ``.env``.
"""

from __future__ import annotations

from wrc_pipeline.config import get_settings

_s = get_settings()

BOT_NAME = "wrc"
SPIDER_MODULES = ["wrc_pipeline.scrapy_app.spiders"]
NEWSPIDER_MODULE = "wrc_pipeline.scrapy_app.spiders"

# --- Identity & politeness ------------------------------------------------
USER_AGENT = _s.user_agent
ROBOTSTXT_OBEY = _s.robotstxt_obey

# --- Concurrency & throttling (I/O-bound: overlap waiting, stay polite) ---
CONCURRENT_REQUESTS_PER_DOMAIN = _s.concurrent_requests_per_domain
DOWNLOAD_DELAY = _s.download_delay          # RANDOMIZE_DOWNLOAD_DELAY (default True) jitters this
DOWNLOAD_TIMEOUT = _s.download_timeout      # bounds the far-past-end pages that hang forever

AUTOTHROTTLE_ENABLED = True
AUTOTHROTTLE_START_DELAY = 1.0
AUTOTHROTTLE_MAX_DELAY = _s.autothrottle_max_delay
AUTOTHROTTLE_TARGET_CONCURRENCY = _s.autothrottle_target_concurrency

# --- Retries --------------------------------------------------------------
# 429 is already in RETRY_HTTP_CODES by default. Our RetryAfterMiddleware
# replaces the built-in RetryMiddleware to honour Retry-After + back off, which
# the built-in does not do.
RETRY_ENABLED = True
RETRY_TIMES = _s.retry_times
# Keep the built-in RetryMiddleware (priority 550) doing the retrying; our
# middleware sits just downstream (551 -> runs first on the response path) and
# adds the Retry-After / backoff pacing the built-in lacks.
DOWNLOADER_MIDDLEWARES = {
    "wrc_pipeline.scrapy_app.middlewares.RetryAfterMiddleware": 551,
}

# --- Misc -----------------------------------------------------------------
# Downloads can be large HTML/PDF; don't warn-spam on big responses.
DOWNLOAD_WARNSIZE = 0
# Requirement 10 wants OUR structured JSON logs to be the signal; keep Scrapy's
# own logging at INFO but let stats dump at the end (free throughput dashboard).
LOG_LEVEL = "INFO"
TELNETCONSOLE_ENABLED = False
REQUEST_FINGERPRINTER_IMPLEMENTATION = "2.7"

# Download + hash + store (MinIO blob + Mongo metadata, idempotent).
ITEM_PIPELINES = {
    "wrc_pipeline.scrapy_app.pipelines.DownloadHashStorePipeline": 300,
}
