"""Custom downloader middleware: polite backoff on 429/503.

Scrapy's built-in RetryMiddleware retries 429/503 but applies **no delay** and
**ignores Retry-After** (it just re-enqueues at lower priority — verified, see
REVIEW_NOTES.md). We keep the built-in retry doing the retrying, and add this
small cooperating middleware that, on a 429/503, raises the domain slot's delay
to honour ``Retry-After`` (or a bounded exponential backoff) so the subsequent
(retried) requests actually wait.

Kept as a standalone middleware (not a RetryMiddleware subclass) so it composes
with the built-in retry without depending on its internal method signatures.
"""

from __future__ import annotations

import time
from email.utils import parsedate_to_datetime

BACKOFF_STATUSES = {429, 503}


def retry_after_seconds(
    header_value: str | None,
    retry_count: int,
    base: float = 1.0,
    cap: float = 60.0,
) -> float:
    """How long to back off before retrying.

    Honours an HTTP ``Retry-After`` header (delta-seconds or an HTTP-date);
    otherwise bounded exponential backoff ``base * 2**retry_count`` capped at
    ``cap``. Pure function => unit-testable.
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


class RetryAfterMiddleware:
    """On 429/503, back the domain off before the built-in retry re-runs it."""

    def __init__(self, max_delay: float = 60.0) -> None:
        self.max_delay = max_delay

    @classmethod
    def from_crawler(cls, crawler):
        return cls(max_delay=crawler.settings.getfloat("AUTOTHROTTLE_MAX_DELAY", 60.0))

    def process_response(self, request, response, spider):
        if response.status in BACKOFF_STATUSES:
            retry_count = request.meta.get("retry_times", 0)
            header = response.headers.get("Retry-After")
            header_value = header.decode("latin-1") if header else None
            delay = retry_after_seconds(header_value, retry_count, cap=self.max_delay)
            self._bump_slot_delay(spider, request, delay)
            spider.logger.warning(
                "backing off status=%s retry_after=%.1fs url=%s",
                response.status, delay, request.url,
            )
        # Return unchanged: the built-in RetryMiddleware performs the retry.
        return response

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
