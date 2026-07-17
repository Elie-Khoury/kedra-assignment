"""Item pipeline: persist a downloaded decision to object storage + Mongo.

By the time an item reaches here, the spider's ``parse_document`` callback has
already fetched the file (as a normal, throttled, retried Scrapy request) and
filled ``file_hash`` / ``content_type`` / ``file_ext`` / ``raw_bytes``. This
pipeline only does storage, and enforces idempotency:

* unchanged content (same identifier + hash already landed) -> skip both writes;
* new/changed content -> content-addressed blob to MinIO + append-only Mongo row.
"""

from __future__ import annotations

from botocore.exceptions import BotoCoreError, ClientError
from pymongo.errors import PyMongoError
from scrapy.exceptions import DropItem

from wrc_pipeline.storage.mongo import MongoRepo
from wrc_pipeline.storage.objectstore import ObjectStore, landing_key

# Failures attributable to the stores themselves (Mongo/MinIO) rather than to our
# own logic. Same families the transform retries on: pymongo and botocore raise
# their OWN error types, which do not inherit from the builtin OSError family.
# DropItem is deliberately NOT in here, so our own "unchanged" control flow below
# passes straight through the except clause rather than being mistaken for a
# storage failure.
_STORAGE_ERRORS = (PyMongoError, BotoCoreError, ClientError, OSError)


class DownloadHashStorePipeline:
    def open_spider(self, spider) -> None:
        settings = spider.settings_obj
        self.landing_bucket = settings.landing_bucket
        self.repo = MongoRepo(settings)
        self.repo.ensure_indexes()
        self.store = ObjectStore(settings)
        self.store.ensure_bucket(self.landing_bucket)

    def close_spider(self, spider) -> None:
        self.repo.close()

    def process_item(self, item, spider):
        if item.file_hash is None:  # defensive: parse_document should have set it
            spider.mark_doc_failure(item, None, "missing_file_hash")
            raise DropItem(f"no hash for {item.identifier}")

        try:
            # Change detection / dedup: if this exact content already landed, the
            # cheapest work is the work we skip (no blob write, no Mongo write).
            if self.repo.has_version(item.identifier, item.file_hash):
                item.raw_bytes = None
                spider.mark_scraped(item, changed=False)
                raise DropItem(f"unchanged {item.identifier}")

            key = landing_key(item.body, item.identifier, item.file_hash, item.file_ext)
            item.file_path = key
            self.store.put_bytes(self.landing_bucket, key, item.raw_bytes, item.content_type)
            inserted = self.repo.upsert_landing(item)
        except _STORAGE_ERRORS as exc:
            # Without this, a Mongo/MinIO blip would propagate out of the pipeline:
            # Scrapy drops the item, but neither mark_scraped nor mark_doc_failure
            # runs, so the decision is silently absent from the partition report
            # (found != scraped + skipped + failed). Record it as a failure with a
            # reason instead -- requirement 10's "log every miss".
            # Deliberately NOT retried here: a blocking backoff would sit on the
            # single Twisted reactor thread and stall the whole crawl.
            item.raw_bytes = None
            spider.mark_doc_failure(item, None, f"store_error: {type(exc).__name__}")
            raise DropItem(f"store error for {item.identifier}: {exc}") from exc

        item.raw_bytes = None  # free the body once stored
        spider.mark_scraped(item, changed=inserted)
        return item
