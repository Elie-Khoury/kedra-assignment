# Decisions log

Every significant choice, the alternatives considered, and why. Written to be
studied before a technical interview — each entry should let you explain the
trade-off out loud, not just recite the choice.

---

### GET requests, no form submission, no headless browser

**Chosen:** plain `scrapy.Request` GETs against
`/en/search/?decisions=1&from=...&to=...&body=...&pageNumber=...`.

**Alternatives considered:** (1) a headless browser (Selenium/Playwright) to
drive the UI like a user; (2) `scrapy.FormRequest` / `FormRequest.from_response`
submitting the ASP.NET WebForms search form (with its `__VIEWSTATE`).

**Why:** live recon (curl, no JS, no cookies) showed the site is fully
server-rendered and the form's POST just 302-redirects to a plain, stateless
GET URL. A headless browser would add ~100-500ms/page of render overhead for
zero benefit — the data is already in the first response. The form POST works
too (viewstate is accepted without cookies or `__EVENTVALIDATION`), but it's
strictly more complex for no gain, since the GET recipe is public and stable.
`FormRequest` is also deprecated in Scrapy 2.16 (in favour of `form2request`),
one more reason to avoid depending on it. **Defend:** "I verified the network
request live before writing a line of Scrapy code, and picked the simplest
mechanism that reproduces it."

### Monthly partitions via a half-open date window

**Chosen:** `month_windows()` snaps to calendar months, yielding
`[start, end_exclusive)` windows; the site's inclusive `from`/`to` params are
derived from that (`end_exclusive - 1 day`).

**Alternatives considered:** weekly partitions; a single unbounded crawl with
no partitioning at all.

**Why:** the assignment's own example is monthly; recon showed no pagination
depth cap on this site, so partitioning here isn't forced by a server
limitation — but it's still the right unit for retry granularity (re-run one
month, not a whole year), Dagster backfill ergonomics, and bounding memory/log
volume per run. Half-open windows avoid double-counting a shared boundary date
and match Dagster's own `TimeWindow` semantics, so the Dagster asset and the
spider's own window generator agree by construction.

### `Body` enum with the live checkbox IDs baked in as data, not magic strings

**Chosen:** `Body.WRC.site_id == "15376"`, etc., confirmed against the live
form HTML.

**Alternatives considered:** free-text config mapping body name -> ID.

**Why:** these four IDs are a fixed property of one site's HTML, not a runtime
config choice — hardcoding *site facts* (as opposed to *pipeline parameters*)
in a typed enum is more defensible than pretending they're configurable when
they aren't. `bodies` (which subset to scrape) IS a legitimate runtime
parameter and is configurable (`WRC_BODIES` / `--bodies`).

### Mongo landing zone: insert-only, unique `(identifier, file_hash)`

**Chosen:** `update_one({identifier, file_hash}, {"$setOnInsert": doc},
upsert=True)` — never a plain `$set` on an existing row.

**Alternatives considered:** upsert by `identifier` alone with `$set` (classic
"latest wins" idempotency); soft-delete/versioning via a separate `version`
counter field.

**Why:** requirement 9 wants "no duplicate records... use hash to detect
changes"; a separate tip says "never delete/update Landing-Zone data." Those
only conflict if you mutate on change. Keying uniqueness on
`(identifier, file_hash)` means: same content, same key, insert is a genuine
no-op (idempotent); changed content gets a *new* key, hence a new document —
a new version, never an overwrite. A `version` counter was considered and
rejected as redundant: the hash itself is already a stable, content-derived
version identifier, and adding a counter would just be another thing that
could drift out of sync with the hash.

### Content-addressed object keys in MinIO

**Chosen:** `{body}/{identifier}/{file_hash}.{ext}`.

**Why:** mirrors the Mongo uniqueness key exactly, so "does this version
exist" is answerable from either store and they can never disagree. Also means
storing an unchanged document twice is a pure no-op at the blob layer too (same
key, same bytes — S3 `PUT` is idempotent for identical content).

### The render-timing comment bug (found during implementation)

**Problem found:** a second run over the *same* window inserted new "versions"
of documents that hadn't actually changed. Diffing two fetches of the same
decision page showed the only difference was a trailing HTML comment the site
injects per-request, e.g. `<!-- Elapsed time: 0.2655999 -->` vs
`<!-- cached or not being index.aspx page --><!-- Elapsed time: 0 -->`.

**Fix:** `documents.py::canonicalize_document()` strips these two known
volatile comment patterns from HTML responses before both hashing and
storing — so the stored file's hash and the computed hash always agree, and
identical decision content always hashes identically regardless of server-side
render/cache state.

**Why this matters for the interview:** it's the single best illustration of
why "hash the bytes" isn't automatically correct — you have to verify the
bytes are actually deterministic first. Caught by re-running the pipeline
twice against the live site and asserting zero new inserts, not by reading the
site's HTML in isolation.

### Classify by `Content-Type` header, not URL extension

**Chosen:** `ext_for_content_type()` maps the *response header* to an
extension; the transform script's PDF-vs-HTML branch reads the *stored*
`content_type` field, never the URL.

**Why:** recon found mixed-case URLs 301-redirecting to lowercase equivalents,
and the assignment explicitly distinguishes PDF/DOC vs HTML handling — trusting
a URL suffix that can be wrong (or absent) would silently misroute documents
through the wrong branch.

### Custom `RetryAfterMiddleware`, not a `RetryMiddleware` subclass

**Chosen:** a standalone downloader middleware at priority 551 (runs just
before the built-in retry on the response path) that, on 429/503, bumps the
domain's download-slot delay and lets the built-in `RetryMiddleware` do the
actual re-enqueue.

**Alternatives considered:** subclassing `RetryMiddleware` and overriding
`process_response`.

**Why:** verified against Scrapy's source that the built-in middleware retries
429/5xx but applies no delay and ignores `Retry-After` entirely — a real gap,
not an assumption. Subclassing worked but triggered a Scrapy 2.16
`ScrapyDeprecationWarning` on every retried response (passing `spider` to
`super().process_response()` is being phased out) — a standalone middleware
that cooperates with, rather than inherits from, the built-in avoids coupling
to an internal method signature that's already mid-deprecation.

### `ROBOTSTXT_OBEY=True` despite the `/en/Cases/` disallow rule

**Chosen:** obey robots.txt at the framework level; document the tension
rather than silently ignore it or silently obey it without comment.

**Why:** live recon found robots.txt disallows `/en/Cases/` (capital-C) while
every decision URL is actually lowercase `/en/cases/...` — under RFC 9309's
case-sensitive path matching, a spec-compliant parser (Scrapy's Protego) does
not block the lowercase URLs. That's a loophole, not permission, and the
assignment explicitly requires downloading these documents — so we proceed,
identifiably (real contactable User-Agent) and conservatively (low
concurrency, throttled), and say so explicitly rather than either pretending
robots.txt is silent on this or blocking ourselves on a technicality the site
operator likely didn't intend either way.

### No `from __future__ import annotations` in `orchestration/definitions.py`

**Problem found:** every other module in this project uses
`from __future__ import annotations` (PEP 563, deferred evaluation — good
practice generally). Adding it to the Dagster definitions module made
`@asset` raise `DagsterInvalidDefinitionError: Cannot annotate context
parameter with type AssetExecutionContext`, even though
`context: AssetExecutionContext` is exactly the documented, current-recommended
signature.

**Root cause:** Dagster validates the `context` parameter by comparing the
*actual annotation object* to `AssetExecutionContext` (`params[0].annotation
not in [AssetExecutionContext, ...]`). With the future-import, the annotation
is the *string* `"AssetExecutionContext"`, not the class — so the identity
check fails even though the class itself is correctly imported and otherwise
unambiguous.

**Fix:** this one file omits the future-import, with a comment explaining why,
so a future edit doesn't "clean it up" and silently reintroduce the bug.

### Dagster over Airflow / Modal

**Chosen:** Dagster, `MonthlyPartitionsDefinition`, two `@asset`s connected by
`deps=[...]`.

**Alternatives considered:** Airflow (also gained asset-partitioning in 3.2,
per REVIEW_NOTES.md); Modal (serverless compute, a different shape of tool
entirely — not really an orchestrator for this use case).

**Why:** Dagster's partitions are a first-class asset property (not bolted on
via DAG scheduling tricks), its local dev loop (`dg dev`) is the fastest to
demo live, and its asset-dependency model (`deps=[landing_decisions]`) *is*
"ingestion and transformation as separate tasks with proper dependency
handling," expressed directly rather than approximated with task ordering.

### The Dagster landing asset runs the crawl in a subprocess, not in-process

**Chosen:** `landing_decisions` shells out to `python -m wrc_pipeline.cli` via
`subprocess.run`, checks the exit code, and surfaces the child's stderr on
failure — rather than calling `run_scrape()` (i.e. `CrawlerProcess`) directly.

**Alternatives considered:** (1) call `run_scrape()` in-process from the asset;
(2) rely on Dagster's default subprocess-per-run execution to isolate it.

**Why:** Scrapy runs on a Twisted reactor, and **a Twisted reactor cannot be
restarted within a process**. Calling `CrawlerProcess().start()` in-process
works for the *first* partition, but the *second* crawl in the same worker
process (exactly what a backfill does) would raise `ReactorNotRestartable`.
Option (2) happens to be safe under Dagster's *default* executor (each run gets
its own subprocess) but is fragile — it silently breaks under
`in_process_executor`, or if a single run ever materialises two crawl assets.
Running each crawl in an explicit subprocess makes reactor isolation a property
of *our* code, not of the deployment's config: safe under any executor, any
backfill size. The cost — losing in-process exception propagation — is handled
by checking the child's return code and re-raising with its stderr, so Dagster
still sees and reports failures. This is the standard, defensible pattern for
driving Scrapy from an orchestrator.

### One partition = one month across all four bodies (not one per body-month)

**Chosen:** `landing_decisions` scrapes all configured bodies inside a single
partition run.

**Alternatives considered:** a dynamic/multi-dimensional partition keyed on
`(body, month)`.

**Why:** at this assignment's scale (500-1000 documents, four bodies) a
per-body-month partition dimension would be premature complexity — Dagster
supports multi-partitions, but every body-month is fast enough (a few dozen
pages at most) that splitting further buys parallelism we don't need yet. If a
future source were high-volume enough that one body dominated a month's
runtime, promoting `body` to a partition dimension is a contained change (the
spider already accepts a `bodies` argument per invocation).

### Config via `pydantic-settings`, not argparse-only or raw `os.environ`

**Chosen:** one `Settings` class, `WRC_`-prefixed env vars, `.env` support,
consumed identically by the spider, the transform script, and the Dagster
assets.

**Why:** the assignment bans hardcoded values outright. A single settings
object (rather than scattered `os.environ.get()` calls) means every tunable
(connection strings, bucket names, concurrency, retry counts) is documented in
one file (`config.py`) and one example file (`.env.example`), and is trivially
overridable in tests by constructing `Settings(...)` directly.

### `structlog` JSON logs, with the per-partition report built from an
in-memory accumulator, not filtered from Scrapy's own log stream

**Chosen:** `PartitionReport` objects, one per `(partition, body)`, mutated as
items are found and scraped, emitted as a single JSON line at spider close.

**Why:** requirement 10 wants an exact shape (found vs scraped vs failures with
url/status/reason, plus a run summary) — trying to reconstruct that after the
fact from Scrapy's own stats/log lines would be fragile and indirect. Building
the counts as the crawl progresses, then emitting them once, is both simpler
and matches the required schema exactly.

### Discovery mode (`--no-download`)

**Chosen:** the spider can list + count records for a date range/body set
without ever fetching a document.

**Why:** lets you preview how many documents a partition covers (and confirm
partitioning behaves) before committing to the download volume — genuinely
useful for a corpus this size, and a natural side effect of how the spider is
already structured (listing and document-fetching are separate callbacks).

### `WRC_SKIP_FETCH_IF_IDENTIFIER_SEEN` (off by default)

**Chosen:** an opt-in flag that skips re-fetching a document if its identifier
has landed at all (any version), rather than always re-fetching to compare
hashes.

**Why:** the site exposes no `ETag`/`Last-Modified` (confirmed live — even
`If-Modified-Since` gets back a 200, not a 304), so there's no free HTTP-level
way to know a document is unchanged without fetching it. Off by default because
published WRC decisions can in principle be corrected/amended, and the default
posture should catch that. On, re-runs become near-instant at the cost of
never detecting an amendment to an already-seen identifier — a real trade-off,
stated rather than hidden.

### Hand-targeted selectors for HTML cleaning, not `trafilatura`/`readability`

**Chosen:** keep `h1.page-title` + `div.content`, drop everything else.

**Why:** the decision page's DOM is simple and stable (verified live), and a
general-purpose boilerplate remover adds a dependency and a layer of "trust the
heuristic" for a single, known site where the exact container is already known.
`UnexpectedPageStructure` is raised (and logged as a per-record failure, not
swallowed) if a page doesn't match, so a genuine site-markup change surfaces
loudly instead of silently producing a wrong or empty document.
