# Architecture

## Partition size: monthly

The corpus is dense enough that pagination alone is fine (no depth cap was found
on the live site — see REVIEW_NOTES.md — so partitioning isn't required to
avoid missing records), but the assignment mandates a time-period iteration
regardless, and monthly is the right unit for other reasons: it caps the blast
radius of a failed run to one month per body (re-run just that partition, not
the whole year), gives Dagster a natural backfill unit, and keeps memory flat
per run. Recon measured ~230-290 WRC records per month at times — small enough
that even the densest body-month finishes in a couple of minutes. If a
source's monthly volume ever grew large enough to make a partition slow to
retry, the fix is switching to weekly partitions for that source/period, not
redesigning the pipeline — `month_windows()` would become `week_windows()`.

## Retries & rate limiting

AutoThrottle (`AUTOTHROTTLE_ENABLED=True`, target concurrency 2, max delay 15s)
paces requests adaptively from observed latency. Scrapy's built-in
`RetryMiddleware` retries 429/5xx (up to `RETRY_TIMES`) but does **not** honour
`Retry-After` or back off — verified against the Scrapy source (REVIEW_NOTES.md).
We added `RetryAfterMiddleware`, which sits alongside the built-in retry and
raises the domain's download-slot delay to the `Retry-After` value (or a
bounded exponential backoff `1s * 2^n`, capped at 60s) before the retry re-runs
the request. `CONCURRENT_REQUESTS_PER_DOMAIN=4` keeps us conservative on a
single government domain. `DOWNLOAD_TIMEOUT=45` guards against the far-past-end
page numbers observed to hang indefinitely during recon.

## Deduplication strategy

`identifier` is the natural key; a unique Mongo index on `(identifier,
file_hash)` makes duplicate insertion impossible at the database level and
turns re-runs into upserts. The landing zone is **insert-only** — a document is
never mutated or deleted (per the assignment's tip). Unchanged content ⇒ same
hash ⇒ no insert (the pipeline drops the item). Changed content ⇒ new hash ⇒ a
new row, i.e. a new *version* of the same identifier, never an overwrite. This
reconciles "never mutate the landing zone" with "detect changes via hash."

One real wrinkle found during implementation: WRC pages embed a per-request
render-timing HTML comment (`<!-- Elapsed time: 0.27 -->`) that changes on
every fetch. Hashing raw bytes would see every re-fetch as "changed" and defeat
idempotency entirely. `documents.py` strips that specific volatile comment
before both hashing and storing, so `file_hash` still equals `sha256` of the
stored file, and identical decision content produces the same hash across runs.

The site exposes no `ETag`/`Last-Modified` (confirmed live), so HTTP-level
conditional GETs can't skip a *fetch* — only the hash comparison can skip the
*storage writes*. An opt-in `WRC_SKIP_FETCH_IF_IDENTIFIER_SEEN` flag additionally
skips the fetch entirely for already-seen identifiers, trading "detect
upstream amendments" for near-instant re-runs; off by default because published
decisions can in principle be amended.

## robots.txt: a named tension, not a hand-wave

robots.txt allows `/en/search/` but disallows `/en/Cases/` — the section every
decision document lives in (served live as lowercase `/en/cases/...`, which
technically escapes the capital-C rule under RFC 9309's case-sensitive path
matching — a casing quirk, not permission). We run with `ROBOTSTXT_OBEY=True`
plus an identifying User-Agent and conservative rate limits, because the
assignment explicitly requires downloading these documents from a public legal
database. The tension is real and worth stating plainly rather than pretending
robots.txt is silent on it.

## What changes for 50+ sources

Don't write 50 bespoke spiders. Each source becomes **configuration + a small
adapter** against a shared contract: how to build a search request, how to
extract fields, what "next page" means. Everything flows through **one common
pipeline** (hash, dedup, storage, structured logging) so behaviour is uniform
regardless of source. `Body` (site-specific enum) and `DecisionsSpider`
(site-specific request/parse logic) are the only WRC-specific pieces today;
factoring the pipeline/models/storage layer out as shared infrastructure (which
it already mostly is) and adding a per-source adapter registry is the natural
next step. Each source gets its own politeness config (concurrency, delay) since
different sites tolerate different load. To scale horizontally: partitions are
already independent units of work, so a distributed queue (e.g. `scrapy-redis`)
lets multiple workers pull partitions in parallel; object storage and a sharded
Mongo scale underneath without further pipeline changes.
