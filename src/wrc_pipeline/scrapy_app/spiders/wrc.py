"""The WRC Decisions spider.

Strategy (confirmed by live recon, see ARCHITECTURE.md / REVIEW_NOTES.md):
the site is server-rendered and the whole search is addressable as a stateless
GET, so we skip the browser and the ASP.NET form entirely and issue the GET
directly, paginating until a page returns zero rows.
"""

from __future__ import annotations

import re
from datetime import date
from urllib.parse import urlencode

import scrapy

from wrc_pipeline.config import get_settings
from wrc_pipeline.models import Body, DecisionItem, PartitionReport
from wrc_pipeline.partitions import TimeWindow, month_windows

_WHITESPACE = re.compile(r"\s+")


def _clean_identifier(raw: str) -> str:
    """Normalise a displayed reference to a compact, filename-safe id.

    ``"IR - SC - 00001785"`` -> ``"IR-SC-00001785"``; ``"ADJ-00047352"`` is
    unchanged. Reference codes have no legitimate internal spaces (the spaces
    are display padding), so collapsing them yields the canonical form that also
    matches the document URL slug.
    """
    return _WHITESPACE.sub("", raw or "").strip()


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
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.settings_obj = get_settings()
        self.search_url = self.settings_obj.search_base_url

        self.window_list: list[TimeWindow] = month_windows(
            date.fromisoformat(start), date.fromisoformat(end)
        )
        codes = [c.strip() for c in (bodies or ",".join(self.settings_obj.bodies)).split(",") if c.strip()]
        self.body_list: list[Body] = [Body.from_code(c) for c in codes]

        # One report per (partition, body); emitted at close (requirement 10).
        self.reports: dict[tuple[str, str], PartitionReport] = {}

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
        )

    def _report_for(self, body: Body, window: TimeWindow) -> PartitionReport:
        key = (window.label, body.code)
        if key not in self.reports:
            self.reports[key] = PartitionReport(partition=window.label, body=body.code)
        return self.reports[key]

    async def start(self):
        for body in self.body_list:
            for window in self.window_list:
                yield self._page_request(body, window, page=1)

    # -- parsing -------------------------------------------------------------
    def parse_results(self, response, body: Body, window: TimeWindow, page: int):
        report = self._report_for(body, window)
        rows = response.css("li.each-item")

        for row in rows:
            ident_raw = (
                row.css("h2.title a::attr(title)").get()
                or row.css("h2.title a::text").get()
                or ""
            )
            identifier = _clean_identifier(ident_raw)
            href = row.css("h2.title a::attr(href)").get()
            if not identifier or not href:
                report.record_failure(response.url, response.status, "unparseable_row")
                continue

            report.records_found += 1
            published = (row.css("span.date::text").get() or "").strip() or None
            description = (row.css("p.description::text").get() or "").strip() or None

            yield DecisionItem(
                identifier=identifier,
                doc_url=response.urljoin(href),
                body=body.code,
                partition_date=window.partition_date,
                description=description,
                published_date=published,
            )

        self.logger.info(
            "page_parsed body=%s partition=%s page=%d rows=%d",
            body.code, window.label, page, len(rows),
        )

        # Empty page => past the end of this window's results: stop paging.
        if rows:
            yield self._page_request(body, window, page + 1)

    # -- reporting -----------------------------------------------------------
    def closed(self, reason: str) -> None:
        """Emit per-(partition, body) reports and a run summary (requirement 10).

        Uses structlog so the output is JSON regardless of Scrapy's own logging.
        """
        from wrc_pipeline.logging import configure_logging, get_logger

        configure_logging()
        log = get_logger("wrc.spider")

        total_found = total_scraped = total_failed = 0
        for report in self.reports.values():
            log.info("partition_report", **report.as_log())
            total_found += report.records_found
            total_scraped += report.records_scraped
            total_failed += len(report.failures)

        log.info(
            "run_summary",
            reason=reason,
            partitions=len({k[0] for k in self.reports}),
            bodies=sorted({k[1] for k in self.reports}),
            records_found=total_found,
            records_scraped=total_scraped,
            records_failed=total_failed,
        )
