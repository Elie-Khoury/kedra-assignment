"""The WRC Decisions spider.

Strategy (confirmed by live recon, see ARCHITECTURE.md / REVIEW_NOTES.md):
the site is server-rendered and the whole search is addressable as a stateless
GET, so we skip the browser and the ASP.NET form entirely and issue the GET
directly, paginating until a page returns zero rows.
"""

from __future__ import annotations

import hashlib
import re
from datetime import date
from urllib.parse import urlencode

import scrapy
from scrapy.spidermiddlewares.httperror import HttpError

from wrc_pipeline.config import get_settings
from wrc_pipeline.documents import canonicalize_document, is_html
from wrc_pipeline.models import Body, DecisionItem, PartitionReport
from wrc_pipeline.partitions import TimeWindow, month_windows
from wrc_pipeline.storage.objectstore import ext_for_content_type

_WHITESPACE = re.compile(r"\s+")


def _clean_identifier(raw: str) -> str:
    """Normalise a displayed reference to a compact, filename-safe id.

    ``"IR - SC - 00001785"`` -> ``"IR-SC-00001785"``; ``"ADJ-00047352"`` is
    unchanged. Reference codes have no legitimate internal spaces (the spaces
    are display padding), so collapsing them yields the canonical form that also
    matches the document URL slug.
    """
    return _WHITESPACE.sub("", raw or "").strip()


def parse_listing_rows(response, body_code: str, partition_date: str) -> list[DecisionItem]:
    """Extract listing metadata from a search-results page.

    Pure w.r.t. spider state (takes a Scrapy response + the two context values)
    so it can be unit-tested against saved fixture HTML. Rows we can't parse
    (missing identifier or href) are skipped; the caller counts them.
    """
    items: list[DecisionItem] = []
    for row in response.css("li.each-item"):
        ident_raw = (
            row.css("h2.title a::attr(title)").get()
            or row.css("h2.title a::text").get()
            or ""
        )
        identifier = _clean_identifier(ident_raw)
        href = row.css("h2.title a::attr(href)").get()
        if not identifier or not href:
            continue
        items.append(
            DecisionItem(
                identifier=identifier,
                doc_url=response.urljoin(href),
                body=body_code,
                partition_date=partition_date,
                description=(row.css("p.description::text").get() or "").strip() or None,
                published_date=(row.css("span.date::text").get() or "").strip() or None,
            )
        )
    return items


class DecisionsSpider(scrapy.Spider):
    """Lists WRC decision records for a date range, one body at a time.

    Run directly::

        scrapy crawl wrc -a start=2024-01-01 -a end=2024-02-01 -a bodies=WRC
    """

    name = "wrc"

    def __init__(
        self,
        start: str,
        end: str,
        bodies: str | None = None,
        download: str = "true",
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.settings_obj = get_settings()
        self.search_url = self.settings_obj.search_base_url
        # Discovery mode: list + report counts without fetching documents.
        # Useful to preview volume / verify partition sizing before a full run.
        self.download = str(download).lower() not in {"false", "0", "no"}

        self.window_list: list[TimeWindow] = month_windows(
            date.fromisoformat(start), date.fromisoformat(end)
        )
        codes = [c.strip() for c in (bodies or ",".join(self.settings_obj.bodies)).split(",") if c.strip()]
        self.body_list: list[Body] = [Body.from_code(c) for c in codes]

        # One report per (partition, body); emitted at close (requirement 10).
        self.reports: dict[tuple[str, str], PartitionReport] = {}

        # Optional fast re-run mode: skip fetching identifiers already landed.
        self._skip_repo = None
        if self.settings_obj.skip_fetch_if_identifier_seen:
            from wrc_pipeline.storage.mongo import MongoRepo

            self._skip_repo = MongoRepo(self.settings_obj)

    # -- request construction ------------------------------------------------
    def _page_url(self, body: Body, window: TimeWindow, page: int) -> str:
        params = {
            "decisions": 1,
            "from": window.query_from,
            "to": window.query_to,
            "legislationsub": "",
            "body": body.site_id,
            "pageNumber": page,
        }
        return f"{self.search_url}?{urlencode(params)}"

    def _page_request(self, body: Body, window: TimeWindow, page: int) -> scrapy.Request:
        return scrapy.Request(
            self._page_url(body, window, page),
            callback=self.parse_results,
            cb_kwargs={"body": body, "window": window, "page": page},
            dont_filter=True,  # each (body,window,page) URL is unique anyway
            errback=self.scrape_errback
        )

    def _report_for(self, body: Body, window: TimeWindow) -> PartitionReport:
        key = (window.label, body.code)
        if key not in self.reports:
            self.reports[key] = PartitionReport(partition=window.label, body=body.code)
        return self.reports[key]

    def _report_by_item(self, item: DecisionItem) -> PartitionReport:
        # Partition label is the YYYY-MM prefix of the ISO partition_date.
        key = (item.partition_date[:7], item.body)
        if key not in self.reports:
            self.reports[key] = PartitionReport(partition=item.partition_date[:7], body=item.body)
        return self.reports[key]

    # -- report mutations (centralised so counts stay consistent) -----------
    def mark_scraped(self, item: DecisionItem, changed: bool) -> None:
        if changed:
            self._report_by_item(item).records_scraped += 1
        else:
            self._report_by_item(item).records_skipped += 1

    def mark_doc_failure(self, item: DecisionItem, status: int | None, reason: str) -> None:
        self._report_by_item(item).record_failure(item.doc_url, status, reason)

    def mark_scrape_failure(self, status: int | None, body: Body, window: TimeWindow, url: str, reason: str) -> None:
        self._report_for(body, window).record_failure(url, status, reason)

    async def start(self):
        for body in self.body_list:
            for window in self.window_list:
                yield self._page_request(body, window, page=1)

    # -- parsing -------------------------------------------------------------
    def parse_results(self, response, body: Body, window: TimeWindow, page: int):
        """Parse one listing page: emit a document request per row, then paginate."""
        report = self._report_for(body, window)
        raw_row_count = len(response.css("li.each-item"))
        items = parse_listing_rows(response, body.code, window.partition_date)
        report.records_found += len(items)
        # Rows present in the HTML but not parseable are logged, not silently lost.
        for _ in range(raw_row_count - len(items)):
            report.record_failure(response.url, response.status, "unparseable_row")

        for item in items:
            # Discovery mode: count the record but don't fetch the document.
            if not self.download:
                continue

            # Fast re-run mode (off by default): don't even fetch a known id.
            if self._skip_repo is not None and self._skip_repo.has_identifier(item.identifier):
                self.mark_scraped(item, changed=False)
                continue

            # Fetch the document itself as a normal throttled/retried request.
            yield scrapy.Request(
                item.doc_url,
                callback=self.parse_document,
                errback=self.doc_errback,
                cb_kwargs={"item": item},
            )

        self.logger.info(
            "page_parsed body=%s partition=%s page=%d rows=%d",
            body.code, window.label, page, raw_row_count,
        )

        # Empty page => past the end of this window's results: stop paging.
        if raw_row_count:
            yield self._page_request(body, window, page + 1)

    def parse_document(self, response, item: DecisionItem):
        """Hash + classify a downloaded document, then hand it to the pipeline.

        Requirement 6b: for HTML we store the whole page (``response.body``);
        the transform step later extracts just the decision content.
        """
        content_type = response.headers.get("Content-Type")
        item.content_type = content_type.decode("latin-1") if content_type else None
        # Strip volatile render-timing boilerplate so the hash reflects content,
        # not the server's per-request timing comment (see documents.py).
        raw = canonicalize_document(response.body, item.content_type)
        item.raw_bytes = raw
        item.file_hash = hashlib.sha256(raw).hexdigest()
        item.file_ext = ext_for_content_type(item.content_type)
        # Enrich metadata with the decision heading — HTML only. A PDF/DOC comes
        # back as a binary Response with no .css(), so guard on content type.
        if is_html(item.content_type):
            item.title = (response.css("div.content h1::text").get() or "").strip() or None
        yield item

    def doc_errback(self, failure):
        """Record a failed document download with URL + status (requirement 10)."""
        item = failure.request.cb_kwargs.get("item")
        status = failure.value.response.status if failure.check(HttpError) else None
        self.mark_doc_failure(item, status, failure.type.__name__)

    def scrape_errback(self, failure):
        """Record a failed scrape."""
        body = failure.request.cb_kwargs.get("body")
        window = failure.request.cb_kwargs.get("window")
        url = failure.request.url
        status = failure.value.response.status if failure.check(HttpError) else None
        self.mark_scrape_failure(status, body, window, url, failure.type.__name__)

    # -- reporting -----------------------------------------------------------
    def closed(self, reason: str) -> None:
        """Emit per-(partition, body) reports and a run summary (requirement 10).

        Uses structlog so the output is JSON regardless of Scrapy's own logging.
        """
        from wrc_pipeline.logging import configure_logging, get_logger

        configure_logging()
        log = get_logger("wrc.spider")

        total_found = total_scraped = total_failed = total_skipped = 0
        for report in self.reports.values():
            log.info("partition_report", **report.as_log())
            total_found += report.records_found
            total_scraped += report.records_scraped
            total_skipped += report.records_skipped
            total_failed += len(report.failures)

        log.info(
            "run_summary",
            reason=reason,
            partitions=len({k[0] for k in self.reports}),
            bodies=sorted({k[1] for k in self.reports}),
            records_found=total_found,
            records_scraped=total_scraped,
            records_skipped=total_skipped,
            records_failed=total_failed,
        )

        if self._skip_repo is not None:
            self._skip_repo.close()
