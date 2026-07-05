"""Retry-After backoff computation."""

import time

from wrc_pipeline.scrapy_app.middlewares import retry_after_seconds


def test_numeric_retry_after_honoured():
    assert retry_after_seconds("10", retry_count=0) == 10.0


def test_numeric_retry_after_capped():
    assert retry_after_seconds("999", retry_count=0, cap=60) == 60.0


def test_http_date_retry_after():
    future = time.strftime("%a, %d %b %Y %H:%M:%S GMT", time.gmtime(time.time() + 30))
    delay = retry_after_seconds(future, retry_count=0, cap=120)
    assert 20 <= delay <= 40  # ~30s ahead, allowing for clock/rounding


def test_exponential_backoff_when_no_header():
    assert retry_after_seconds(None, retry_count=0, base=1) == 1.0
    assert retry_after_seconds(None, retry_count=1, base=1) == 2.0
    assert retry_after_seconds(None, retry_count=3, base=1) == 8.0


def test_backoff_capped():
    assert retry_after_seconds(None, retry_count=20, base=1, cap=60) == 60.0
