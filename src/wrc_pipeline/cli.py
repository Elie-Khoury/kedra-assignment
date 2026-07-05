"""Command-line entrypoint for the scraper.

    wrc-scrape --start 2024-01-01 --end 2024-04-01 --bodies WRC,LC

``run_scrape`` is the reusable core; ``scrape_main`` is the argparse wrapper
exposed both as the ``wrc-scrape`` script and via ``python -m wrc_pipeline.cli``
(which the Dagster landing asset invokes as a subprocess — see
orchestration/definitions.py for why it shells out rather than calling in-process).
"""

from __future__ import annotations

import argparse
import os

from scrapy.crawler import CrawlerProcess
from scrapy.utils.project import get_project_settings

# Ensure Scrapy finds our settings even when launched outside the project root
# (e.g. from a Dagster process with a different cwd).
os.environ.setdefault("SCRAPY_SETTINGS_MODULE", "wrc_pipeline.scrapy_app.settings")


def run_scrape(
    start: str,
    end: str,
    bodies: str | None = None,
    download: bool = True,
    settings_overrides: dict | None = None,
) -> None:
    """Run the WRC spider for a date range. Blocks until the crawl finishes.

    ``start``/``end`` are ISO dates (end exclusive); ``bodies`` is a comma-list
    of body codes (WRC,LC,ET,EAT) or ``None`` for all configured bodies;
    ``download=False`` is discovery mode (list + report counts, no downloads).
    """
    settings = get_project_settings()
    if settings_overrides:
        settings.update(settings_overrides)
    process = CrawlerProcess(settings)
    process.crawl(
        "wrc", start=start, end=end, bodies=bodies, download=str(download).lower()
    )
    process.start()  # blocks until the crawl completes


def scrape_main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Scrape WRC decisions for a date range.")
    parser.add_argument("--start", required=True, help="ISO start date, e.g. 2024-01-01")
    parser.add_argument("--end", required=True, help="ISO end date (exclusive), e.g. 2024-04-01")
    parser.add_argument("--bodies", default=None, help="comma list: WRC,LC,ET,EAT (default: all)")
    parser.add_argument(
        "--no-download",
        action="store_true",
        help="discovery mode: list + report record counts without downloading documents",
    )
    args = parser.parse_args(argv)
    run_scrape(args.start, args.end, args.bodies, download=not args.no_download)


if __name__ == "__main__":
    scrape_main()
