"""Transformation script: landing zone -> cleaned "silver" zone.

Given a date range: read landing metadata from Mongo, pull each file from
MinIO, pass PDFs/DOCs through untouched, extract just the decision content
from HTML (stripping nav/header/footer chrome), recompute the hash, rename to
``identifier.ext``, and write both the file (new bucket) and metadata (new
collection) — never touching the landing zone.

Idempotent: the transformed collection has the same unique
``(identifier, file_hash)`` index as landing, so re-running a date range is a
no-op for anything already transformed.

Run directly::

    wrc-transform --start 2024-01-01 --end 2024-02-01
"""

from __future__ import annotations

import argparse
import hashlib

from tenacity import retry, retry_if_exception_type, stop_after_attempt, wait_exponential

from wrc_pipeline.config import Settings, get_settings
from wrc_pipeline.documents import is_html
from wrc_pipeline.logging import configure_logging, get_logger
from wrc_pipeline.storage.mongo import MongoRepo
from wrc_pipeline.storage.objectstore import ObjectStore
from wrc_pipeline.transform.html_clean import UnexpectedPageStructure, extract_decision_content

# Retriable I/O errors (network blips against Mongo/MinIO) get a bounded
# exponential backoff; a bad page's UnexpectedPageStructure is NOT retried —
# retrying wouldn't change a parsing outcome, it would just delay the failure.
_retry_io = retry(
    reraise=True,
    stop=stop_after_attempt(4),
    wait=wait_exponential(multiplier=1, min=1, max=10),
    retry=retry_if_exception_type((ConnectionError, TimeoutError, OSError)),
)


@_retry_io
def _fetch_bytes(store: ObjectStore, bucket: str, key: str) -> bytes:
    return store.get_bytes(bucket, key)


@_retry_io
def _store_bytes(store: ObjectStore, bucket: str, key: str, data: bytes, content_type: str | None) -> None:
    store.put_bytes(bucket, key, data, content_type)


@_retry_io
def _upsert(repo: MongoRepo, doc: dict) -> bool:
    return repo.upsert_transformed(doc)


def run_transform(start: str, end: str, settings: Settings | None = None) -> dict:
    """Transform every landing record with ``start <= partition_date < end``.

    Returns a summary dict (also logged) of counts: found / transformed / failed.
    """
    configure_logging()
    log = get_logger("wrc.transform")
    settings = settings or get_settings()

    repo = MongoRepo(settings)
    repo.ensure_indexes()
    store = ObjectStore(settings)
    store.ensure_bucket(settings.silver_bucket)

    found = transformed = failed = 0
    failures: list[dict] = []

    try:
        for record in repo.iter_landing_between(start, end):
            found += 1
            identifier = record["identifier"]
            try:
                raw = _fetch_bytes(store, settings.landing_bucket, record["file_path"])

                if is_html(record.get("content_type")):
                    out_bytes = extract_decision_content(raw)
                else:
                    out_bytes = raw  # PDF/DOC: pass through untouched (requirement 6a)

                new_hash = hashlib.sha256(out_bytes).hexdigest()
                new_key = f"{identifier}.{record['file_ext']}"  # rename to identifier.ext

                # Idempotent + crash-safe: skip if already transformed; otherwise
                # write the blob FIRST, then the metadata — so a metadata row
                # never points at a missing silver object.
                if repo.has_transformed_version(identifier, new_hash):
                    transformed += 1
                    continue
                _store_bytes(store, settings.silver_bucket, new_key, out_bytes, record.get("content_type"))
                _upsert(
                    repo,
                    {
                        "identifier": identifier,
                        "body": record["body"],
                        "partition_date": record["partition_date"],
                        "source_file_hash": record["file_hash"],
                        "file_path": new_key,
                        "file_hash": new_hash,
                        "content_type": record.get("content_type"),
                        "transform_version": 1,
                    },
                )
                transformed += 1

            except UnexpectedPageStructure as exc:
                failed += 1
                failures.append({"identifier": identifier, "reason": f"unexpected_page_structure: {exc}"})
            except Exception as exc:  # noqa: BLE001 - one bad record must not abort the run
                failed += 1
                failures.append({"identifier": identifier, "reason": f"{type(exc).__name__}: {exc}"})
    finally:
        repo.close()

    summary = {
        "partition_start": start,
        "partition_end": end,
        "records_found": found,
        "records_transformed": transformed,
        "records_failed": failed,
        "failures": failures,
    }
    log.info("transform_summary", **summary)
    return summary


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Clean + rename landing documents into the silver zone.")
    parser.add_argument("--start", required=True, help="ISO start date, e.g. 2024-01-01")
    parser.add_argument("--end", required=True, help="ISO end date (exclusive), e.g. 2024-02-01")
    args = parser.parse_args(argv)
    run_transform(args.start, args.end)


if __name__ == "__main__":
    main()
