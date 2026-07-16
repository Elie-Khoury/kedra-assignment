"""Item pipeline: persist a downloaded decision to object storage + Mongo.

By the time an item reaches here, the spider's ``parse_document`` callback has
already fetched the file (as a normal, throttled, retried Scrapy request) and
filled ``file_hash`` / ``content_type`` / ``file_ext`` / ``raw_bytes``. This
pipeline only does storage, and enforces idempotency:

* unchanged content (same identifier + hash already landed) -> skip both writes;
* new/changed content -> content-addressed blob to MinIO + append-only Mongo row.
"""

from __future__ import annotations

from scrapy.exceptions import DropItem

from wrc_pipeline.storage.mongo import MongoRepo
from wrc_pipeline.storage.objectstore import ObjectStore, landing_key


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
        item.raw_bytes = None  # free the body once stored
        spider.mark_scraped(item, changed=inserted)
        return item
