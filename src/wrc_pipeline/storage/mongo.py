"""MongoDB metadata store.

Landing is **insert-only / append-only**: the unique index on
``(identifier, file_hash)`` makes re-runs idempotent (unchanged docs are
no-ops) while a genuinely changed document lands as a NEW version row — we
never mutate or delete an existing record. This reconciles requirement 9
("no duplicate records, detect changes via hash") with the tip "don't
delete/update Landing-Zone data".
"""

from __future__ import annotations

from datetime import datetime, timezone

from pymongo import ASCENDING, MongoClient, UpdateOne
from pymongo.errors import PyMongoError

from wrc_pipeline.config import Settings
from wrc_pipeline.models import DecisionItem


def _now() -> datetime:
    return datetime.now(timezone.utc)


class MongoRepo:
    """Thin, testable wrapper over the two collections."""

    def __init__(self, settings: Settings) -> None:
        self._client = MongoClient(settings.mongo_uri)
        self._db = self._client[settings.mongo_db]
        self.landing = self._db[settings.landing_collection]
        self.transformed = self._db[settings.transformed_collection]

    # -- setup ---------------------------------------------------------------
    def ensure_indexes(self) -> None:
        """Create indexes. Idempotent — safe to call on every run."""
        # (identifier, file_hash) unique => idempotency + change-versioning.
        self.landing.create_index(
            [("identifier", ASCENDING), ("file_hash", ASCENDING)], unique=True
        )
        # Supports the transform script's "fetch by date range" query.
        self.landing.create_index([("partition_date", ASCENDING), ("body", ASCENDING)])
        self.landing.create_index([("identifier", ASCENDING)])
        self.transformed.create_index(
            [("identifier", ASCENDING), ("file_hash", ASCENDING)], unique=True
        )

    # -- landing reads -------------------------------------------------------
    def has_identifier(self, identifier: str) -> bool:
        """Any version of this identifier already landed? (skip-fetch optimisation)."""
        return self.landing.find_one({"identifier": identifier}, {"_id": 1}) is not None

    def has_version(self, identifier: str, file_hash: str) -> bool:
        """This exact content already landed? (change detection / dedup)."""
        return (
            self.landing.find_one(
                {"identifier": identifier, "file_hash": file_hash}, {"_id": 1}
            )
            is not None
        )

    def iter_landing_between(self, start_iso: str, end_iso: str):
        """Yield landing records with ``start_iso <= partition_date < end_iso``.

        Used by the transform script (requirement: "given start/end date, fetch
        metadata from mongo").
        """
        cursor = self.landing.find(
            {"partition_date": {"$gte": start_iso, "$lt": end_iso}}
        )
        yield from cursor

    # -- landing writes (append-only) ---------------------------------------
    def upsert_landing(self, item: DecisionItem) -> bool:
        """Insert a landing record if this (identifier, file_hash) is new.

        Uses ``$setOnInsert`` so an existing version is never mutated
        (append-only). Returns True if a new row was inserted, False if it
        already existed (the idempotent no-op path).
        """
        doc = {
            "identifier": item.identifier,
            "title": item.title,
            "description": item.description,
            "published_date": item.published_date,
            "doc_url": item.doc_url,
            "body": item.body,
            "partition_date": item.partition_date,
            "file_path": item.file_path,
            "file_hash": item.file_hash,
            "content_type": item.content_type,
            "file_ext": item.file_ext,
            "first_seen_at": _now(),
        }
        result = self.landing.update_one(
            {"identifier": item.identifier, "file_hash": item.file_hash},
            {"$setOnInsert": doc},
            upsert=True,
        )
        return result.upserted_id is not None

    # -- transformed reads/writes -------------------------------------------
    def has_transformed_version(self, identifier: str, file_hash: str) -> bool:
        return (
            self.transformed.find_one(
                {"identifier": identifier, "file_hash": file_hash}, {"_id": 1}
            )
            is not None
        )

    def upsert_transformed(self, doc: dict) -> bool:
        doc = {**doc, "transformed_at": _now()}
        result = self.transformed.update_one(
            {"identifier": doc["identifier"], "file_hash": doc["file_hash"]},
            {"$setOnInsert": doc},
            upsert=True,
        )
        return result.upserted_id is not None

    def close(self) -> None:
        self._client.close()
