"""Domain types: the four tribunal bodies, the scraped record, and the
per-partition reporting accumulator.

Kept free of Scrapy/Mongo imports so they can be unit-tested in isolation and
reused by both the spider and the transform script.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum


class Body(Enum):
    """A WRC search "Body" filter.

    ``site_id`` is the value the site's checkbox submits (confirmed live on
    2026-07-05); ``code`` is our short, stable key used in storage paths,
    config and logs.
    """

    WRC = ("15376", "WRC", "Workplace Relations Commission")
    LABOUR_COURT = ("3", "LC", "Labour Court")
    EQUALITY_TRIBUNAL = ("1", "ET", "Equality Tribunal")
    EAT = ("2", "EAT", "Employment Appeals Tribunal")

    def __init__(self, site_id: str, code: str, label: str) -> None:
        self.site_id = site_id
        self.code = code
        self.label = label

    @classmethod
    def from_code(cls, code: str) -> "Body":
        for body in cls:
            if body.code == code:
                return body
        raise ValueError(f"Unknown body code: {code!r} (expected one of {[b.code for b in cls]})")


@dataclass
class DecisionItem:
    """One scraped decision. Populated in two stages:

    1. the spider fills the listing metadata (identifier..partition_date);
    2. the download pipeline fills the file fields (file_path..file_ext).

    A dataclass (not ``scrapy.Item``) keeps it plain-Python and directly
    unit-testable; Scrapy handles dataclass items natively via itemadapter.
    """

    # --- from the search listing -----------------------------------------
    identifier: str
    doc_url: str
    body: str  # Body.code
    partition_date: str  # ISO date (window start), e.g. "2024-01-01"
    description: str | None = None
    title: str | None = None
    published_date: str | None = None  # raw "DD/MM/YYYY" as shown; may be empty

    # --- filled by the download pipeline ---------------------------------
    file_path: str | None = None      # object-storage key
    file_hash: str | None = None      # sha256 hex of the raw bytes
    content_type: str | None = None   # from the response header, not the URL
    file_ext: str | None = None       # derived from content_type
    raw_bytes: bytes | None = None    # transient: document body in flight; never persisted


@dataclass
class PartitionReport:
    """Accounting for one ``(partition, body)`` slice, emitted as a structured
    log line. Directly satisfies requirement 10 and the "scrape N or N-X, log
    every X with a reason" tip.
    """

    partition: str  # e.g. "2024-01"
    body: str        # Body.code
    records_found: int = 0
    records_scraped: int = 0
    records_skipped: int = 0
    failures: list[dict] = field(default_factory=list)  # {url, status, reason}

    def record_failure(self, url: str, status: int | None, reason: str) -> None:
        self.failures.append({"url": url, "status": status, "reason": reason})

    def as_log(self) -> dict:
        return {
            "partition": self.partition,
            "body": self.body,
            "records_found": self.records_found,
            "records_scraped": self.records_scraped,
            "records_skipped": self.records_skipped,
            "records_failed": len(self.failures),
            "failures": self.failures,
        }
