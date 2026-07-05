"""Date-window partitioning.

Requirement 3: given ``start_date`` and ``end_date``, iterate on a time-period
basis (e.g. monthly). This module turns a date range into a list of half-open
month windows ``[start, end_exclusive)`` and formats them for the site's
``from``/``to`` query params (which are inclusive of the last day).
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

from dateutil.relativedelta import relativedelta


@dataclass(frozen=True)
class TimeWindow:
    """A half-open window ``[start, end_exclusive)``.

    Half-open matches Dagster's ``TimeWindow`` semantics and avoids
    double-counting month boundaries.
    """

    start: date
    end_exclusive: date

    @property
    def label(self) -> str:
        """Partition label, e.g. ``2024-01`` (used in logs and as partition key)."""
        return self.start.strftime("%Y-%m")

    @property
    def partition_date(self) -> str:
        """ISO date stored on every record (window start)."""
        return self.start.isoformat()

    @property
    def query_from(self) -> str:
        """Site ``from`` param, ``DD/MM/YYYY``."""
        return self.start.strftime("%d/%m/%Y")

    @property
    def query_to(self) -> str:
        """Site ``to`` param, ``DD/MM/YYYY`` — inclusive, so the last day of the
        window (end_exclusive minus one day)."""
        return (self.end_exclusive - relativedelta(days=1)).strftime("%d/%m/%Y")


def month_windows(start: date, end: date) -> list[TimeWindow]:
    """Split ``[start, end)`` into calendar-month windows.

    ``start`` is snapped down to the first of its month so partitions align to
    real calendar months (matching Dagster's ``MonthlyPartitionsDefinition``).
    ``end`` is exclusive.
    """
    if end <= start:
        raise ValueError(f"end_date ({end}) must be after start_date ({start})")

    windows: list[TimeWindow] = []
    cursor = start.replace(day=1)
    while cursor < end:
        nxt = cursor + relativedelta(months=1)
        windows.append(TimeWindow(start=cursor, end_exclusive=nxt))
        cursor = nxt
    return windows
