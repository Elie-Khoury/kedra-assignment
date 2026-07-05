"""Custom downloader middleware.

Scrapy's built-in RetryMiddleware retries 429/503 but applies **no delay** and
**ignores Retry-After** (it just re-enqueues at lower priority — verified, see
REVIEW_NOTES.md). For a polite public-sector crawler we want to actually back
off when the server asks us to. ``RetryAfterMiddleware`` adds that: on 429/503
it raises the domain slot's delay to honour ``Retry-After`` (or a bounded
exponential backoff) before the standard retry re-runs the request.
"""

from __future__ import annotations

import time
from email.utils import parsedate_to_datetime

from scrapy.downloadermiddlewares.retry import RetryMiddleware
from scrapy.utils.response import response_status_message

BACKOFF_STATUSES = {429, 503}


def retry_after_seconds(
    header_value: str | None,
    retry_count: int,
    base: float = 1.0,
    cap: float = 60.0,
) -> float:
    """How long to back off before retrying.

    Honours an HTTP ``Retry-After`` header (either a delta-seconds integer or an
    HTTP-date); otherwise falls back to bounded exponential backoff
    ``base * 2**retry_count`` capped at ``cap``. Pure function => unit-testable.
    """
    if header_value:
        value = header_value.strip()
        if value.isdigit():
            return min(float(value), cap)
        try:  # HTTP-date form, e.g. "Wed, 21 Oct 2026 07:28:00 GMT"
            when = parsedate_to_datetime(value)
            delta = when.timestamp() - time.time()
            if delta > 0:
                return min(delta, cap)
        except (TypeError, ValueError):
            pass
    return min(base * (2 ** retry_count), cap)


class RetryAfterMiddleware(RetryMiddleware):
    """RetryMiddleware that backs off on 429/503 before retrying."""

    def process_response(self, request, response, spider):
        if response.status in BACKOFF_STATUSES:
            retry_count = request.meta.get("retry_times", 0)
            header = response.headers.get("Retry-After")
            header_value = header.decode("latin-1") if header else None
            delay = retry_after_seconds(header_value, retry_count)

            self._bump_slot_delay(spider, request, delay)
            spider.logger.warning(
                "backing off status=%s retry_after=%.1fs url=%s",
                response.status, delay, request.url,
            )
            reason = response_status_message(response.status)
            return self._retry(request, reason, spider) or response
        return super().process_response(request, response, spider)

    @staticmethod
    def _bump_slot_delay(spider, request, delay: float) -> None:
        """Raise this domain's download-slot delay so the whole domain waits.

        Best-effort: Scrapy's slot internals vary by version, so any failure
        degrades gracefully to the standard retry + AutoThrottle pacing.
        """
        try:
            downloader = spider.crawler.engine.downloader
            key = downloader.get_slot_key(request)
            slot = downloader.slots.get(key)
            if slot is not None:
                slot.delay = max(slot.delay, delay)
        except Exception:  # pragma: no cover - defensive, version-dependent
            pass
