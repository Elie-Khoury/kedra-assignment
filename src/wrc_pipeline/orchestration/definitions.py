"""Dagster orchestration: ingest -> transform as two dependent, partitioned assets.

WHY Dagster (see ARCHITECTURE.md / DECISIONS.md for the full comparison):
native monthly time-partitions map directly onto requirement 3 ("iterate on a
time-period basis"), and the asset graph gives ingest -> transform a first-class,
independently backfillable dependency (requirement: "ingestion and
transformation as separate tasks with proper dependency handling").

Run locally with:  dagster dev -m wrc_pipeline.orchestration.definitions
"""

# NOTE: deliberately NOT using `from __future__ import annotations` here.
# Dagster's @asset decorator validates the `context` parameter's type hint by
# comparing the actual annotation object to AssetExecutionContext; PEP 563
# (postponed evaluation) would turn that into the string "AssetExecutionContext"
# instead, and Dagster's check fails on the string. Every other module in this
# project uses the future-import; this one can't.

import subprocess
import sys

from dagster import (
    AssetExecutionContext,
    Definitions,
    MonthlyPartitionsDefinition,
    asset,
)

from wrc_pipeline.transform.run import run_transform

# A monthly partition per body-month is coarser-grained than we'd like (one
# run scrapes all four bodies for the month), but keeps the asset graph simple
# and matches the assignment's example ("monthly partitions between
# 01-01-2024 and 01-01-2025"). See DECISIONS.md for the finer-grained
# alternative (one partition per body x month) and why we didn't need it at
# this volume.
monthly_partitions = MonthlyPartitionsDefinition(start_date="2024-01-01")


@asset(partitions_def=monthly_partitions, pool="wrc_domain")
def landing_decisions(context: AssetExecutionContext) -> None:
    """Scrape all configured bodies for one monthly partition into the landing zone.

    The crawl runs in a **subprocess** (``python -m wrc_pipeline.cli``), not
    in-process. This is deliberate: Scrapy runs on a Twisted reactor that
    cannot be restarted within a process, so calling ``CrawlerProcess`` directly
    would break the second partition of any backfill that reuses the worker. A
    fresh subprocess per partition sidesteps that entirely, regardless of
    Dagster's executor/launcher config. See DECISIONS.md.

    ``pool="wrc_domain"`` is what keeps that subprocess design polite. Every
    throttle knob (CONCURRENT_REQUESTS_PER_DOMAIN, DOWNLOAD_DELAY, AutoThrottle)
    is per-CrawlerProcess, and separate processes don't coordinate -- so a
    parallel backfill would put N x 4 simultaneous connections on ONE government
    site, each AutoThrottle blind to its siblings. Reactor-safety and global
    politeness are orthogonal: the pool adds the cap ABOVE the process boundary,
    so at most one landing crawl touches the domain at a time however wide the
    backfill is. The limit itself lives in dagster.yaml (``default_limit: 1``),
    which is only read when DAGSTER_HOME points at the repo root.

    Deliberately NOT applied to ``transformed_decisions``: that asset only talks
    to Mongo/MinIO, never the website, so it can still run partitions in parallel.

    Idempotent: re-running a partition re-fetches but only inserts genuinely
    new/changed (identifier, file_hash) rows (see storage/mongo.py).
    """
    window = context.partition_time_window  # half-open [start, end)
    start, end = window.start.date().isoformat(), window.end.date().isoformat()
    context.log.info(f"landing_decisions partition={context.partition_key} window=[{start}, {end})")

    result = subprocess.run(
        [sys.executable, "-m", "wrc_pipeline.cli", "--start", start, "--end", end],
        capture_output=True,
        text=True,
    )
    if result.stdout:
        context.log.info(result.stdout[-4000:])  # the structured run_summary lives here
    if result.returncode != 0:
        raise RuntimeError(
            f"scrape subprocess failed (exit {result.returncode}): {result.stderr[-2000:]}"
        )


@asset(partitions_def=monthly_partitions, deps=[landing_decisions])
def transformed_decisions(context: AssetExecutionContext) -> None:
    """Clean + rename landing documents for one monthly partition into the silver zone.

    Depends on ``landing_decisions`` for the SAME partition key, so Dagster
    only lets this run after that month's ingest has completed.
    """
    window = context.partition_time_window
    start, end = window.start.date().isoformat(), window.end.date().isoformat()
    context.log.info(f"transformed_decisions partition={context.partition_key} window=[{start}, {end})")
    run_transform(start=start, end=end)


defs = Definitions(assets=[landing_decisions, transformed_decisions])
