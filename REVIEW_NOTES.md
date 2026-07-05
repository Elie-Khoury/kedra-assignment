# REVIEW_NOTES — fact-check of GUIDE.md

**Date:** 2026-07-05.
**Method:** every technical claim was checked against official documentation (Scrapy, Dagster, PyMongo, MinIO, boto3, PyPI) or against the **live** workplacerelations.ie site (raw `curl` probes, sequential and polite, ~40 requests total). Every claim that came back *incorrect* or *partially correct* was then independently re-derived by a second, adversarial check against the primary source before GUIDE.md was edited. All 13 adversarial checks upheld the corrections.

**Verdict legend:** ✅ Verified as written · ✏️ Corrected in guide · 🔧 Tightened (right idea, wording/detail fixed) · ➕ Added (was missing).

---

## 1. Scrapy — core & versions

| Claim (guide §) | Verdict | Finding | Source |
|---|---|---|---|
| "Scrapy 2.13 (2025)" as the version anchor (§2) | ✏️ | 2.13 released May 2025, but current stable is **2.16.0 (May 19, 2026)**, Python ≥ 3.10. Guide now says "since 2.13 … current stable is 2.16". | https://pypi.org/project/Scrapy/ · https://docs.scrapy.org/en/latest/news.html |
| 2.13 made the asyncio reactor the default (§2) | ✅ | 2.13.0 changed default `TWISTED_REACTOR` to `twisted.internet.asyncioreactor.AsyncioSelectorReactor`; unchanged through 2.16. | https://docs.scrapy.org/en/latest/news.html |
| `async def start()` replaces `start_requests()` (§2 skeleton) | ✅ | Introduced 2.13; `start_requests()` deprecated; skeleton's signature matches current docs (`async start() -> AsyncIterator`). | https://docs.scrapy.org/en/latest/topics/spiders.html |
| "Historically it ran on Twisted … native asyncio reactor" (§2) | ✏️ | Scrapy **still runs on Twisted**; the "asyncio reactor" is Twisted's `AsyncioSelectorReactor` layered on asyncio. (A truly reactor-free mode is experimental in 2.15+, `TWISTED_REACTOR_ENABLED=False`.) Reworded. | https://docs.scrapy.org/en/latest/topics/asyncio.html |
| Single-process, non-blocking, no thread management (§2) | ✅ | Accurate simplification (internal Twisted thread pool exists for DNS etc. — `REACTOR_THREADPOOL_MAXSIZE`, default 10 — but user-invisible). | https://docs.scrapy.org/en/latest/topics/settings.html#reactor-threadpool-maxsize |

## 2. Scrapy — concurrency & AutoThrottle

| Claim (guide §) | Verdict | Finding | Source |
|---|---|---|---|
| `CONCURRENT_REQUESTS` = 16 default, global in-flight cap (§3.2) | ✅ | "Default: 16 … maximum number of concurrent requests performed by the downloader." | https://docs.scrapy.org/en/latest/topics/settings.html#concurrent-requests |
| `CONCURRENT_REQUESTS_PER_DOMAIN` default 8 (§3.2) | ✏️ | Library fallback is 8, but since **2.13.3 `startproject` writes `= 1`** (plus `DOWNLOAD_DELAY = 1`) into new projects' settings.py. Guide now warns to check generated settings. | https://docs.scrapy.org/en/latest/topics/settings.html#concurrent-requests-per-domain |
| (implicit) `CONCURRENT_REQUESTS_PER_IP` interplay | ➕ | Deprecated in Scrapy 2.14.0 (Jan 2026); absent from 2.16 docs. Guide notes to ignore older tutorials using it. | https://docs.scrapy.org/en/latest/news.html |
| AutoThrottle setting names (§3.3) | ✅ | All five names exact. Defaults: START_DELAY 5.0, MAX_DELAY 60.0, TARGET_CONCURRENCY 1.0, ENABLED False. Guide's values were overrides presented without the defaults — defaults now annotated. | https://docs.scrapy.org/en/latest/topics/autothrottle.html#settings |
| AutoThrottle mechanics: delay ≈ latency / N (§3.3) | 🔧 | Verified, with nuance now stated: next delay = **average** of previous and target; **non-200 responses can raise but never lower** the delay; clamped between `DOWNLOAD_DELAY` and `AUTOTHROTTLE_MAX_DELAY`; TARGET_CONCURRENCY is a target average, not a hard cap. | https://docs.scrapy.org/en/latest/topics/autothrottle.html#throttling-algorithm |
| AutoThrottle respects per-domain caps (§3.8 implied) | ✅ | "It will respect CONCURRENT_REQUESTS_PER_DOMAIN and never set a download delay lower than DOWNLOAD_DELAY." | https://docs.scrapy.org/en/latest/topics/autothrottle.html#autothrottle-target-concurrency |
| "add mild randomisation" (§3.3 box) | ✏️ | Already built in: `RANDOMIZE_DOWNLOAD_DELAY` default True, 0.5–1.5× jitter, active only when `DOWNLOAD_DELAY` > 0. Guide reworded. | https://docs.scrapy.org/en/latest/topics/settings.html#randomize-download-delay |

## 3. Scrapy — retries, cache, forms, misc

| Claim (guide §) | Verdict | Finding | Source |
|---|---|---|---|
| RetryMiddleware retries transient errors; 429 handling (§3.3) | ✅/✏️ | `RETRY_ENABLED` True, `RETRY_TIMES` 2 (extra attempts), `RETRY_HTTP_CODES` = [500, 502, 503, 504, 522, 524, 408, **429**] — 429 included by default. | https://docs.scrapy.org/en/latest/topics/downloader-middleware.html |
| "honour 429 Retry-After; back off" as if built in (§3.3, §8) | ✏️ **major** | Built-in RetryMiddleware has **no delay, no backoff, and ignores `Retry-After`** — it re-enqueues a copy at lower priority (`RETRY_PRIORITY_ADJUST = -1`). Retry-After support is a still-open feature request (scrapy/scrapy#3849). Custom downloader middleware (around the documented `get_retry_request()` helper) is required. Guide corrected in §3.3 and §8. | https://docs.scrapy.org/en/latest/_modules/scrapy/downloadermiddlewares/retry.html · https://github.com/scrapy/scrapy/issues/3849 |
| HttpCacheMiddleware for dev replay, never ship on (§3.4) | ✅ | `HTTPCACHE_ENABLED` False by default; default DummyPolicy caches everything, docs describe it for faster testing/offline dev; `HTTPCACHE_EXPIRATION_SECS` 0 = never expires. (Production caching would use RFC2616Policy — guide's "never ship it on" kept as intended advice.) | https://docs.scrapy.org/en/latest/topics/downloader-middleware.html |
| FormRequest as the way to submit the search form (§2 skeleton) | ✏️ **major** | Two reasons removed from skeleton: (1) `scrapy.FormRequest` / `from_response` **deprecated in Scrapy 2.16** in favour of the `form2request` library; (2) the live site doesn't need a form submission at all — plain GET works (see §6 below). Skeleton rewritten around `scrapy.Request` + `urlencode`, with a note on FormRequest/form2request. | https://docs.scrapy.org/en/latest/news.html |
| `FormRequest.from_response` pre-fills hidden fields (viewstate) | ✅ | Confirmed (docs: pre-populates `<input type="hidden">` values, picks up form method/action) — kept as a mentioned fallback for POST-only sites. | https://docs.scrapy.org/en/2.13/topics/request-response.html |
| Scrapy dumps run stats: requests, items, bytes, status counts, elapsed (§3.7) | ✅ | `STATS_DUMP` True by default; CoreStats provides `item_scraped_count`, `elapsed_time_seconds`, `downloader/response_status_count/*`, etc. | https://docs.scrapy.org/en/latest/topics/settings.html · https://docs.scrapy.org/en/latest/topics/benchmarking.html |
| Keep-alive connection reuse by default (§3.6) | ✅ | Default HTTP/1.1 handler uses a persistent Twisted `HTTPConnectionPool` (`persistent=True`). Established from source, not docs prose. | https://github.com/scrapy/scrapy/blob/master/scrapy/core/downloader/handlers/http11.py |
| gzip compression on by default (§3.6) | ✅ | `COMPRESSION_ENABLED` True (gzip/deflate; brotli/zstd if installed). | https://docs.scrapy.org/en/latest/topics/downloader-middleware.html |

## 4. Dagster (§6)

| Claim | Verdict | Finding | Source |
|---|---|---|---|
| Snippet valid on current Dagster | ✅ | Current stable dagster 1.13.12 (Jul 2, 2026). `MonthlyPartitionsDefinition(start_date="YYYY-MM-DD")`, `@asset(partitions_def=...)`, `deps=[asset_fn]`, `context.partition_time_window` all current, none deprecated. | https://pypi.org/project/dagster/ · https://docs.dagster.io/api/dagster/partitions · https://docs.dagster.io/guides/build/partitions-and-backfills/partitioning-assets |
| Bare `context` param | 🔧 | Works, but current docs always annotate `context: AssetExecutionContext` — snippet updated. | https://docs.dagster.io/api/dagster/execution |
| `dagster dev` as the local UI command | ✏️ | The `dagster` CLI is officially "superseded" by `dg`; docs now use `dg dev`. Guide updated (old command still works). | https://docs.dagster.io/api/clis/cli |
| (implicit) assets load on their own | ➕ | Assets must be registered in a `Definitions(assets=[...])` object for `dg dev` to load them — added to snippet. | https://docs.dagster.io/api/dagster/definitions |
| (implicit) window semantics | ➕ | `TimeWindow` is **half-open [start, end)** — matters for date-range queries (use `>= start, < end`); `MonthlyPartitionsDefinition` needs a first-of-month start_date or the first month is skipped. Added as snippet comments. | https://docs.dagster.io/api/dagster/partitions |
| "Airflow 3.2 added asset partitioning too" (§6 aside) | ✅ | Apache Airflow 3.2.0 (Apr 7, 2026) blog headlines asset partitioning (CronPartitionTimetable, partitioned backfills). Verified at headline level only — feature depth not assessed. | https://airflow.apache.org/blog/airflow-3.2.0/ |
| "Software-defined Assets" doc page name (§6, §10) | ✏️ | Current docs call the section "Assets" / "Asset definitions"; resources section is "External resources". Reading list updated. | https://docs.dagster.io/guides/build/assets |

## 5. PyMongo / MinIO / support libraries (§4, §5, §7, §10)

| Claim | Verdict | Finding | Source |
|---|---|---|---|
| `update_one(..., upsert=True)` idempotent upsert | ✅ | PyMongo 4.17.0 current (Apr 2026); API as described. | https://pymongo.readthedocs.io/en/stable/api/pymongo/collection.html |
| `create_index("identifier", unique=True)` enforces + speeds dedup | ✅ | Both string and list forms valid; unique index blocks duplicates (`DuplicateKeyError`). | https://www.mongodb.com/docs/languages/python/pymongo-driver/current/indexes/ · https://pymongo.readthedocs.io/en/stable/api/pymongo/errors.html |
| `bulk_write` + `UpdateOne(..., upsert=True)` batched upserts | ✅ | As documented; `ordered=False` attempts all ops (possibly parallel). | https://pymongo.readthedocs.io/en/stable/api/pymongo/operations.html |
| MinIO: `minio/minio` image, `minio` client, put_object flow (§5) | ✏️ | Docker Hub `minio/minio` **archived/frozen ~Sep 2025** (still works); maintained community image `quay.io/minio/minio`; MinIO's own docs now push a license-gated AIStor image. Client: official, but `put_object` requires `length` (or `fput_object`), and master has switched to keyword-only args — guide now says pin `minio~=7.2`. Defaults added: ports 9000/9001, `minioadmin:minioadmin`. | https://hub.docker.com/r/minio/minio · https://raw.githubusercontent.com/minio/minio-py/7.2.20/docs/API.md |
| boto3 with `endpoint_url` for MinIO | ✅ | Documented override for S3-compatible endpoints. | https://docs.aws.amazon.com/boto3/latest/reference/core/session.html |
| pydantic-settings / structlog / tenacity / BS4 `.decompose()` | ✅ | All exist, maintained (pydantic-settings 2.14.2, structlog 26.1.0, tenacity 9.1.4), and do what the guide claims. | https://pypi.org/project/pydantic-settings/ · https://pypi.org/project/structlog/ · https://tenacity.readthedocs.io/en/latest/ · https://www.crummy.com/software/BeautifulSoup/bs4/doc/ |
| PyMongo reading list pointer (§10) | ➕ | Narrative docs moved off readthedocs to mongodb.com driver pages (old tutorial URLs 301). Noted in §10. | https://www.mongodb.com/docs/languages/python/pymongo-driver/current/get-started/ |

## 6. Live site — search mechanics (§1, §2)

All observed directly with `curl` (no JS, no cookie jar) on 2026-07-05.

| Claim | Verdict | Finding | Source |
|---|---|---|---|
| Server-rendered, no headless browser needed (§1, §3) | ✅ **confirmed live** | Full form and result rows present in raw HTML over plain HTTP; no cookies/session needed anywhere (the `ASP.NET_SessionId` cookie is set but never required). | https://www.workplacerelations.ie/en/search/?advance=true |
| Four body checkboxes + start/finish dates + keyword (§1) | ✅ | Exact inputs found (`ctl00$ContentPlaceHolder_Main$CB2$CB2_0..3`, `TextBox2`/`TextBox3` dates, `TextBox1` keyword). Checkbox values: EAT=2, Equality Tribunal=1, Labour Court=3, WRC=15376. | https://www.workplacerelations.ie/en/search/?advance=true |
| Replicate the request directly (§1) | ✏️ **simplified** | It's ASP.NET WebForms (~372 KB `__VIEWSTATE`, no `__EVENTVALIDATION`), but the POST 302-redirects to a clean GET: `/en/search/?decisions=1&q=…&from=DD/MM/YYYY&to=DD/MM/YYYY&body=<ids>&pageNumber=<n>`. GET works standalone, stateless, cookie-free — **no viewstate handling needed at all**. Guide rewritten around the GET recipe. | 302 Location header from POST to https://www.workplacerelations.ie/en/search/?advance=true; e.g. https://www.workplacerelations.ie/en/search/?decisions=1&from=01/01/2024&to=31/01/2024&legislationsub=&body=15376 |
| Date formats | ➕ | Inputs accept `DD/MM/YYYY` **and** ISO `YYYY-MM-DD` (both verified to filter correctly); results display `DD/MM/YYYY` (day-first). Some old records have an **empty** date span. Added to guide. | https://www.workplacerelations.ie/en/search/?decisions=1&from=2024-01-01&to=2024-01-31&legislationsub=&body=15376 |
| Result-row selectors | ➕ | `li.each-item` → `h2.title a` (ref + href), `span.date`, `p.description`, `span.refNO`. Used in the rewritten skeleton. | https://www.workplacerelations.ie/en/search/?decisions=1&from=01/01/2024&to=31/01/2024&legislationsub=&body=15376 |

## 7. Live site — pagination & documents (§1, §3, §8)

| Claim | Verdict | Finding | Source |
|---|---|---|---|
| 10 results per page, tens of thousands of records (§1) | ✅ | 10 `li.each-item` per page; broad search reported "Shows 1 to 10 of **65203** results" (2026-07-05). | https://www.workplacerelations.ie/en/search/?advance=true (POST response) |
| **A pagination depth cap exists** (§1 WATCH OUT, §8) | ✏️ **major — wrong** | **No cap.** Pages 2, 100, 500, 1000, 3000 and the true last page 6521 (3 items) all served correctly. Page 6522 (one past end) = fast HTTP 200 "There are no search results fitting your keywords", 0 items, no pager → the stop condition. Pages 7000/10000/100000 **hang with zero bytes** until client timeout (45–90 s observed) → always set timeouts. Guide's cap-driven partition-size argument rewritten. | https://www.workplacerelations.ie/en/search/?decisions=1&legislationsub=&body=2,1,3,15376&pageNumber=6521 |
| **Result links are a PDF/HTML mix** (§1) | ✏️ **major — wrong for listings** | 93/93 sampled result links (across bodies, years 2015–2026, pages 1→6521) were `.html` under `/en/cases/YYYY/<month>/<ref>.html`. Zero PDFs in listings. PDF/DOC branch kept (the assignment mandates it) but the guide now states reality + says to trust `Content-Type`, not extensions. | https://www.workplacerelations.ie/en/search/?decisions=1&legislationsub=&body=2,1,3,15376&pageNumber=1 |
| Extension vs Content-Type | ➕ | Spot checks matched (`text/html; charset=utf-8` for case pages; `application/pdf` for a site PDF) — but mixed-case URLs 301-redirect to lowercase, so follow redirects and read final headers. Added to guide. | https://www.workplacerelations.ie/en/publications_forms/decisions_information_guide.pdf |
| Total-count banner | ➕ | "Shows 1 to 10 of N" appears on the POST response but the div is **empty on GET pager pages** — count rows as you page; don't rely on the banner. Added to guide. | GET pages 2/100/500 vs POST response |
| Page weight | ➕ | Results pages are ~800 KB of HTML (the advanced-search page alone carries a ~372 KB viewstate) — bandwidth/politeness consideration added. | https://www.workplacerelations.ie/en/search/?advance=true |

## 8. Live site — robots.txt (§3)

| Claim | Verdict | Finding | Source |
|---|---|---|---|
| "respect robots.txt where reasonable" (§3.3 box) | ✏️ **major** | robots.txt (single `User-agent: *` group, Disallow-only) **allows `/en/search/`** but **disallows `/Cases/`, `/en/Cases/`, `/ga/Cases/`, `/ga/Casanna/`** — the section containing every decision document (served lowercase `/en/cases/…`; the capital-C rule fails RFC 9309 case-sensitive matching, so a spec-strict parser like Scrapy's Protego would technically allow the lowercase URLs — a casing loophole, not permission). Also disallows the legacy `*_Import/` tribunal archives. Guide now names the tension explicitly instead of hand-waving. | https://www.workplacerelations.ie/robots.txt |
| Crawl-delay relevant to the crawl | ✏️ | **No Crawl-delay directive exists** — any delay is self-imposed courtesy. | https://www.workplacerelations.ie/robots.txt |
| Sitemap as an enumeration path | ✏️ | No `Sitemap:` line in robots.txt. An undeclared `/sitemap.xml` exists but holds only ~995 URLs (browse pages + samples) — cannot enumerate the corpus; the search results remain the enumeration path. | https://www.workplacerelations.ie/robots.txt · https://www.workplacerelations.ie/sitemap.xml |

---

## Could NOT verify — don't rely on these blindly

1. **PDF/DOC links inside individual decision pages.** Only search-listing links were sampled (93/93 HTML). Whether some case *pages* link out to PDF/DOC attachments was **not audited** — the PDF branch is kept because the assignment mandates it, but treat "no PDFs anywhere" as unproven.
2. **The count banner on the first GET page.** Populated on a POST response; observed empty on GET pager pages 2/100/500. Whether a first GET page (`pageNumber=1` or omitted) populates it was not isolated. Design around counting rows.
3. **POST behaviour is not fully pinned down.** One probe's POST 302-redirected (Post/Redirect/Get); another got a directly rendered results page with the count banner. Both were observed; the exact trigger (button field, params) wasn't isolated. Irrelevant if you use GET-only, which is the guide's recommendation.
4. **HEAD requests / `Last-Modified` / `ETag` on case pages** (relevant to §3.4's "cheap HEAD request" idea) were **not probed**. The guide's wording is hedged ("where possible") — verify before building on it.
5. **The far-past-end hang** (pageNumber ≥ 7000 → no response) reproduced 3×, but it's server behaviour that could change; the timeout advice stands regardless.
6. **Corpus total 65,203** is a snapshot (2026-07-05, all four bodies). The assignment screenshot showed 62,789 — consistent growth, but expect the number to move.
7. **Airflow 3.2 asset partitioning** verified against the official Apache blog headline only; feature depth/maturity not assessed.
8. **MinIO keyword-only API change** is on the client's unreleased master branch — the `minio~=7.2` pin advice assumes it ships as-is.

## Notes on scope

- Scrapy claims were checked against the **latest** docs (2.16) plus release notes back to 2.13; where behaviour differs between 2.13 and 2.16 (FormRequest, per-domain defaults, PER_IP), the guide now says so.
- Live-site probes were polite (sequential, browser UA, hard timeouts) and read-only.
- Everything corrected in GUIDE.md traces to a row in the tables above; nothing was changed on memory alone.
