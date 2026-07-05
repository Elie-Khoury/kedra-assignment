# Building a Legal-Document Scraping Pipeline — Study Guide

*Reference guide for the Kedra software-developer take-home (WRC scraper). Companion to the assignment PDF. This file is the canonical, editable version.*

You already own most of the hard parts of this: MongoDB (deeply), Docker & Compose, Redis, config/12-factor thinking, and clean service architecture. What is genuinely new is the **scraping framework (Scrapy)**, the **data-engineering framing** (landing zone → transform), and a **data orchestrator**. This guide targets those gaps and spends most of its length on efficiency & performance — because that is where an experienced backend engineer earns or loses the interview.

> **HOW THE ASSIGNMENT IS SCORED (read this first):** Strip away the requirements and three things are being tested: (1) can you build a **robust, idempotent ingestion pipeline** that survives being re-run and partially failing; (2) do you understand **performance for I/O-bound work** — concurrency, throttling, and not repeating work; (3) can you **reason about scale** (the doc says "design as if for 1000×" and asks how you'd support 50+ sources). Every design choice must be defensible out loud — they explicitly grade understanding, not output.

---

## 1. Understand the target before writing code

The site is the WRC/Labour Court *Decisions & Determinations* database. Facts you can confirm yourself that change the whole approach:

- It is a **server-rendered search form** (classic request/response HTML), not a JavaScript single-page app. That almost certainly means you do **not** need a headless browser (Selenium/Playwright) — the single biggest performance decision you'll make.
- The form has the four **bodies** as checkboxes (Employment Appeals Tribunal, Equality Tribunal, Labour Court, Workplace Relations Commission) plus **Start Date / Finish Date** and a keyword box.
- Results are **paginated** (10 per page) over a very large corpus (tens of thousands of records total).
- Each result links either to a **PDF** or to an **HTML decision page** — you must handle both, and the assignment treats them differently.

Your first task (before any Scrapy code): open the site in your browser, turn on **DevTools → Network**, run a search, page through results, and watch exactly what request the page makes. Is it a GET with query parameters in the URL, or a form POST? What are the parameter names for body, dates, and page number? You are going to **replicate that request directly** in Scrapy rather than "clicking" the page.

> **THE #1 EFFICIENCY LEVER — talk to the endpoint, not the browser:** A headless browser renders CSS, runs JS, and paints pixels — hundreds of milliseconds and lots of memory per page, and it barely parallelises. Issuing the same HTTP request Scrapy-native is 10–100× cheaper and scales cleanly. If a site is server-rendered (this one is), a browser is pure waste. Rule of thumb: only reach for a browser when the data literally does not exist in the HTML response and is injected by JavaScript. Verify with "View Source" / the Network tab — don't assume.

> **WATCH OUT — pagination caps:** The corpus is huge and search UIs almost always **cap how deep you can paginate** (e.g. you can see "1–10 of 62,789" but the site refuses to serve past page N). This is *the* reason the assignment forces date partitioning: slice each body's results into windows small enough that every window returns fewer records than that cap, so you can page through **all** of them. Test the cap early — it directly drives your partition size.

---

## 2. Scrapy — the framework you have to learn

Scrapy is an async crawling framework. The mental model maps almost perfectly onto something you already know cold — the **Node.js event loop**. It is single-process, non-blocking, and I/O-concurrent: you never manage threads. You *yield* Requests (the engine schedules and downloads them concurrently) and *yield* Items (structured records that flow through a pipeline). Historically it ran on Twisted; as of Scrapy 2.13 (2025) it defaults to a native **asyncio** reactor, so modern spiders use `async def`.

### The moving parts (learn these five names)

- **Spider** — your class. It produces starting requests, and its callback methods parse responses and yield more Requests (follow pagination, follow a document link) or yield Items.
- **Selectors** — how you pull fields out of HTML, via CSS (`response.css(...)`) or XPath. This is your BeautifulSoup equivalent, built in.
- **Item** — the record schema (identifier, title, description, date, doc URL, partition_date, …).
- **Item Pipeline** — a chain each Item passes through. **This is where your real logic lives**: dedup check, download the file, compute the hash, write to Mongo and object storage.
- **Middlewares & Settings** — cross-cutting behaviour: retries, throttling, user-agent, caching.

A spider is small — the skeleton looks like this:

```python
import scrapy

class DecisionsSpider(scrapy.Spider):
    name = "wrc"

    def __init__(self, start_date, end_date, **kw):
        super().__init__(**kw)
        # windows + bodies are computed from config, then yielded as requests

    async def start(self):                       # replaces start_requests()
        for body in self.bodies:
            for win in self.windows:             # e.g. one per month
                yield scrapy.FormRequest(
                    self.search_url,
                    formdata=self.query(body, win),   # the params you found in DevTools
                    cb_kwargs={"body": body, "win": win},
                    callback=self.parse_results,
                )

    def parse_results(self, response, body, win):
        for row in response.css("div.result"):   # selectors from the real markup
            yield {
                "identifier":  row.css("...").get(),
                "description": row.css("...").get(),
                "published":   row.css("...").get(),
                "doc_url":     response.urljoin(row.css("a::attr(href)").get()),
                "body":        body,
                "partition_date": win.start,
            }
        if (nxt := response.css("a.next::attr(href)").get()):
            yield response.follow(nxt, self.parse_results,
                                  cb_kwargs={"body": body, "win": win})
```

And the pipeline is where idempotency, hashing, and storage happen:

```python
class StorePipeline:
    def open_spider(self, spider):
        self.db = connect_mongo(); self.blob = connect_minio()   # from config

    def process_item(self, item, spider):
        existing = self.db.landing.find_one({"identifier": item["identifier"]})
        raw = download(item["doc_url"])            # stream to a temp file, don't hold in RAM
        digest = sha256(raw)                        # change-detection key
        if existing and existing.get("file_hash") == digest:
            raise DropItem("unchanged")             # <-- the fast path on re-runs
        key = f"{item['body']}/{item['identifier']}"
        self.blob.put(key, raw)
        item["file_path"] = key
        item["file_hash"] = digest
        self.db.landing.update_one({"identifier": item["identifier"]},
                                   {"$set": dict(item)}, upsert=True)
        return item
```

What to actually read: the official Scrapy *Tutorial*, then the *Architecture overview*, *Item Pipeline*, and *AutoThrottle* pages. Those four cover 90% of what you need. Build a 10-line spider against this site the same day you start — the framework clicks fast once you see one request round-trip.

---

## 3. Efficiency & performance — what it means and how to get it

This is the section the recruiter cares about, so it's worth being precise. "Performant" is not a vibe — it's measurable, and for a scraper it means something specific.

### 3.1 Define the metrics first

You can't optimise what you don't name. For this pipeline the numbers that matter are:

- **Throughput** — documents fully processed per minute (fetched + stored + recorded). This is the headline number.
- **Latency per request** — how long the server takes to answer; you don't control it, but you throttle around it.
- **Wasted work** — requests and downloads you didn't need to make (re-downloads, re-parsing). The cheapest work is work you skip.
- **Memory footprint** — does it stay flat at 500 docs and at 500,000, or does it grow with the corpus?
- **DB / storage round-trips** — one-at-a-time writes vs batched.

### 3.2 It's an I/O-bound problem — so concurrency, not parallelism

Your scraper spends ~99% of its time *waiting* on the network, not computing. Adding CPU cores or multiprocessing does almost nothing for waiting. The win is **concurrency**: have many requests in flight at once so the waiting overlaps. Scrapy does this natively — that's the whole point of the event-loop model. You tune it with two settings:

```python
CONCURRENT_REQUESTS            = 16   # total requests in flight across the whole crawl
CONCURRENT_REQUESTS_PER_DOMAIN = 8    # cap for this single site (politeness lever)
```

This is exactly the Node.js intuition: one thread, thousands of overlapping I/O operations. The difference between a slow and a fast scraper here is almost never CPU — it's how many requests you safely keep in flight.

### 3.3 The core tension: fast vs. blocked — and how AutoThrottle resolves it

The assignment says "the fastest way… without getting blocked." Those pull in opposite directions: hammer the server and you get rate-limited (429) or banned, which is *far* slower than being polite. The professional answer is **AutoThrottle**, Scrapy's adaptive throttler. Instead of a fixed delay you guess at, it measures the server's response latency and continuously adjusts: if a response takes `L` seconds and you want `N` concurrent requests, it aims for a delay of `L / N`. It speeds up when the server is happy and backs off when latency climbs or errors appear.

```python
AUTOTHROTTLE_ENABLED            = True
AUTOTHROTTLE_START_DELAY         = 1.0
AUTOTHROTTLE_MAX_DELAY           = 15.0   # ceiling when the server is slow
AUTOTHROTTLE_TARGET_CONCURRENCY  = 4.0    # avg parallel requests it aims for
RETRY_ENABLED = True
RETRY_TIMES   = 3                          # retry transient 5xx / timeouts
# honour 429 Retry-After; back off, don't just re-hammer
```

> **"Not getting blocked" done right:** For a public government legal database, aggressive evasion (rotating proxies, faking browsers) is both unnecessary and a bad look in an interview. The correct posture is **polite and sustainable**: send a real, identifiable User-Agent with a contact; respect robots.txt where reasonable; cap per-domain concurrency; add mild randomisation; and **back off on 429/503** instead of retrying instantly. Politeness isn't the opposite of speed — it's what lets you run for hours without being cut off.

### 3.4 The fastest request is the one you never send

This is the idea that turns "idempotency" from a correctness requirement into a **performance** feature. On the second run over the same date range, a well-built pipeline should do almost nothing: check the identifier, see the hash is unchanged, skip the download entirely. Two techniques:

- **Hash-based dedup** — store the file's SHA-256; if it's already stored and the hash matches, skip. (How to know the hash without downloading? Where possible use a cheap HEAD request or the record's own metadata; otherwise download-then-compare, still skipping the expensive DB/storage writes.)
- **HTTP cache while developing** — turn on Scrapy's `HttpCacheMiddleware` so that while you iterate on parsing you replay cached responses instead of re-hitting the live site. (Development only — never ship it on, or you'll serve stale data.)

### 3.5 Memory: stay flat regardless of corpus size

- **Stream downloads to disk/storage in chunks** — never read a whole PDF into a Python `bytes` just to hash and upload it. Hash as you stream.
- **Use generators / yield** — Scrapy's yield-per-item design is already streaming; don't defeat it by building giant in-memory lists of all results.
- **Batch writes** — accumulate items and use Mongo bulk upserts instead of one round-trip per record. Fewer network hops to the DB = higher throughput.

### 3.6 Cheap wins in network & database

- **Keep-alive / connection pooling** — Scrapy reuses TCP connections by default; don't fight it.
- **gzip compression** — on by default; leaves less bytes on the wire.
- **A unique index on `identifier`** — makes the dedup lookup O(index) instead of a collection scan, and enforces "no duplicate records" at the database level for free.
- **Projections** — when you only need the hash to compare, fetch only that field, not the whole document.

### 3.7 Measure it — or you're guessing

Scrapy emits **stats** at the end of every run: requests made, items scraped, bytes downloaded, response-status counts, and elapsed time. That is your throughput dashboard for free. Add timing to your structured logs (records/second per partition), and if something is slow, profile the hot path rather than optimising by feel. In the interview, being able to say "I measured 40 docs/min at concurrency 8, the bottleneck was the server's latency not my code, here's the stat that shows it" is worth more than any clever trick.

### 3.8 A throttling cheat-sheet

| Posture | Settings (starting point) | When |
|---|---|---|
| Polite / fragile site | `PER_DOMAIN=2, AUTOTHROTTLE on, TARGET=1.0` | Unknown site, or you're seeing 429s |
| Balanced (default here) | `PER_DOMAIN=8, AUTOTHROTTLE on, TARGET=4.0` | A stable public site like the WRC |
| Aggressive | `PER_DOMAIN=16, small fixed delay, no throttle` | Only if you own the target / have permission |

Start balanced, watch the error rate and latency in the stats, and let AutoThrottle find the sweet spot. Tune `PER_DOMAIN` first; only touch delay once concurrency is 1.

---

## 4. Idempotency & the data model (your Mongo strength)

This part plays to what you know. The design is small:

- **Natural key** = the record `identifier` (e.g. ADJ-00054658). Put a **unique index** on it. Writes become `update_one(..., upsert=True)` — re-running never creates a duplicate.
- **Change detection** = SHA-256 of the file bytes, stored on the record. Same identifier + same hash → nothing to do. Different hash → the document changed upstream.
- **file_path** on the record points at the object-storage key so metadata and blob stay linked.

> **WATCH OUT — an apparent contradiction to resolve:** one Tip says **never delete or update Landing-Zone data**, but requirement 9 wants you to **detect changes** via hash. These only conflict if you try to overwrite. Resolve it by making the landing zone **immutable/append-only**: unchanged → skip; changed → store a **new version** (e.g. key it by identifier + hash, or add a version field) rather than mutating the old one. Be ready to explain that choice — it's exactly the kind of trade-off they'll probe.

---

## 5. Infrastructure pieces to pick up

### Object storage (blob store) — new, but small

Use **MinIO**: an S3-compatible object store that runs as one Docker container (`minio/minio`). You talk to it with `boto3` or the `minio` Python client — create a bucket, `put_object`, done. Blobs (PDFs/HTML) live here, *not* in Mongo; the DB holds only metadata plus the storage key. That separation (metadata store vs. blob store) is a core data-engineering pattern and worth stating explicitly.

### NoSQL, Docker Compose, config, logging

- **MongoDB** in Docker (you know this) — two collections: a landing collection and, later, a transformed collection.
- **Docker Compose** wires Mongo + MinIO + your pipeline into one `up`. Reviewers should clone and run with one command — that alone signals seniority.
- **Config** — the doc bans hardcoded values. Use `pydantic-settings` (or `python-dotenv`) so connection strings, bucket names, partition size, dates, and concurrency all come from env/.env. This is just 12-factor, which you already apply at Eurisko.
- **Structured JSON logs** — use `structlog` (or `python-json-logger`). The doc is specific about contents: current partition, body being scraped, records found vs. successfully scraped, every failed download with its URL and error code, and a run summary at the end. Design the log schema up front to hit each of those.

> **Turn the "X failed" rule into a feature:** The doc says if a window has 200 records you must scrape 200, or 200−X where **every one of the X is logged with a reason**. Bake this into the pipeline as a per-partition counter: found, succeeded, and a structured list of failures `{url, status, reason}`. Emit it in the end-of-partition summary. Reliable, auditable accounting of failures is exactly what a "scalable scraping pipeline" company is hiring for.

---

## 6. Orchestration — use Dagster (and why)

The doc says running from the CLI is acceptable but an orchestrator "carries significant weight." Take that weight. An orchestrator gives you dependency handling (ingest → transform), retries, scheduling, observability, and — crucially here — **partitions**. Of the three options offered (Dagster, Airflow, Modal), **Dagster** is the strongest fit for this specific task:

- **Native date partitions** are its best-in-class feature and map *directly* onto requirement 3. You declare a monthly partition scheme once (`MonthlyPartitionsDefinition`) and each month is a first-class, independently runnable, back-fillable unit. That is the assignment's "iterate on a time-period basis" requirement, for free.
- **Best local dev experience** — `dagster dev` gives you a local UI with the asset graph, run history, and logs. Great for a take-home and great to demo live in the interview.
- **Assets model your two zones naturally** — a landing asset and a transformed asset with an explicit dependency between them *is* "ingestion and transformation as separate tasks with proper dependency handling."
- **IO Managers / resources** cleanly separate "how data is stored" (Mongo, MinIO) from "how it's computed," and let you inject test doubles — which is why Dagster is so testable.

(For context you can mention: Airflow 3.2 added asset partitioning too but carries heavier ops overhead for a greenfield take-home; Modal is serverless *compute*, a different shape of tool. Dagster wins on partitioning + local DX for this job.)

The shape you're aiming for:

```python
from dagster import asset, MonthlyPartitionsDefinition

monthly = MonthlyPartitionsDefinition(start_date="2024-01-01")

@asset(partitions_def=monthly)
def landing_decisions(context):          # one run per month, per the partition key
    window = context.partition_time_window
    run_scrapy(window)                    # ingest that month across all four bodies

@asset(partitions_def=monthly, deps=[landing_decisions])
def transformed_decisions(context):       # depends on landing -> runs after it
    window = context.partition_time_window
    transform(window)                     # BeautifulSoup clean, rename, new bucket + collection
```

Learn: Dagster's *Software-defined Assets*, *Partitions & Backfills*, and *Resources/IO Managers* pages. A weekend is enough to get this running locally.

---

## 7. The transformation script

A separate step that reads the landing zone and produces a cleaned "silver" layer. Given a date range, it fetches metadata from Mongo, pulls each file from MinIO, and:

- **PDF/DOC → leave untouched** (pass through).
- **HTML → extract just the decision content** with BeautifulSoup, dropping nav bars, headers, footers and buttons (see the highlighted "Relevant content" region in the assignment screenshot). Then **recompute the hash** on the cleaned file.
- **Rename every file to `identifier.ext`**, store in a **new** bucket, and write metadata (new path + new hash) to a **new** collection. Never touch the landing data.

BeautifulSoup approach: identify the main content container in the decision page and keep it, or strip known boilerplate with `.decompose()`. For a more robust boilerplate remover you can mention `trafilatura` or `readability-lxml`, but hand-targeting the content div is usually cleaner and easier to defend for a single known site. Use `tenacity` for retry with exponential backoff on the storage/DB calls in this plain-Python script.

---

## 8. The ARCHITECTURE.md questions — rehearse these

They ask for a one-page write-up on four things. Prepare a crisp position on each:

- **Partition size** — the trade-off: too small = lots of tiny queries and overhead; too large = risk hitting the pagination cap (so you miss records), coarser retries, more memory per unit, less parallelism. **Monthly** is a sensible default given the volume; justify it against the cap you measured, and note you'd go weekly for the densest bodies/years if a month exceeds the cap.
- **Retries & rate limiting** — AutoThrottle for adaptive pacing + RetryMiddleware with bounded exponential backoff + honouring 429/Retry-After. One or two sentences.
- **Deduplication** — identifier as the natural unique key (unique index) + SHA-256 content hash for change detection; re-runs are near-no-ops.
- **Scaling to 50+ sources** — the big one (next).

> **KEY IDEA — 50+ sources:** lead with your architecture instinct. Don't write 50 bespoke spiders. Define each source as **configuration + a small adapter** against a shared, well-defined contract (how to build the search request, how to extract the fields), feed everything through **one common pipeline** that normalises to a shared schema and handles dedup/hash/storage/logging identically, and give each source its own politeness config. This is the same **plugin / interface-driven** design you use for microservices at Eurisko — say that out loud. Then scale horizontally: partitions are independent, so workers (e.g. scrapy-redis for a shared distributed queue) can run them in parallel; object storage and a sharded Mongo scale under it. That answer signals exactly the seniority they're screening for.

---

## 9. A tight study / build sequence

In dependency order — learn a piece, then wire it in. Don't study everything before building.

1. **Recon** — DevTools on the site; find the search request, params, pagination, the result cap, PDF vs HTML links.
2. **Scrapy core** — tutorial + one throwaway spider that lists results for one body/one month.
3. **Extraction** — selectors for all metadata fields; add the download step (stream + hash).
4. **Storage** — MinIO + Mongo in Docker Compose; wire the item pipeline (upsert + blob + path + hash).
5. **Idempotency & logging** — unique index, hash-skip on re-run, structured JSON logs with the required fields.
6. **Throttling & measurement** — AutoThrottle + retries; read the Scrapy stats and tune.
7. **Orchestration** — wrap ingest + transform as two Dagster assets, monthly partitions, run a backfill.
8. **Transformation** — BeautifulSoup HTML cleaning, rename, new bucket + collection.
9. **Write-up** — ARCHITECTURE.md + the run instructions .md, and rehearse defending every choice.

---

## 10. What to read (curated, not a firehose)

- **Scrapy docs** — Tutorial, Architecture overview, Item Pipeline, AutoThrottle, HttpCache, Settings. (docs.scrapy.org)
- **Dagster docs** — Software-defined Assets, Partitions & Backfills, Resources / IO Managers. (docs.dagster.io)
- **MinIO** — Docker quickstart + the Python client / boto3 S3 examples.
- **PyMongo** — upserts, `create_index(unique=True)`, bulk write operations.
- **BeautifulSoup** — searching the tree, `.decompose()`; skim `trafilatura` for boilerplate removal.
- **pydantic-settings** for config; **structlog** for JSON logging; **tenacity** for retries.

---

## Interview-readiness checklist

They explicitly said you must explain **every** decision. If you can answer all of these confidently, you're ready:

- [ ] Why Scrapy, and why no headless browser for this site (server-rendered → async HTTP is 10–100× cheaper).
- [ ] Why the work is I/O-bound, and why that means concurrency — not more CPU — is the performance lever.
- [ ] How AutoThrottle works (delay ≈ latency / target-concurrency) and why it beats a guessed fixed delay.
- [ ] Why politeness (real UA, per-domain caps, backing off on 429) is what keeps you fast, not what slows you down.
- [ ] How idempotency makes re-runs near-instant, and how the SHA-256 hash detects changes.
- [ ] How you reconciled "don't mutate the landing zone" with "detect changes" (append/version, don't overwrite).
- [ ] Why metadata lives in Mongo and blobs live in MinIO — the metadata-store / blob-store split.
- [ ] How you chose the partition size, and how the pagination cap drove it.
- [ ] Why Dagster, and how assets + monthly partitions map onto the ingest → transform requirement.
- [ ] How you measured throughput (Scrapy stats) and where the real bottleneck was.
- [ ] What you'd change for 50+ sources (config + adapters + shared pipeline + horizontal scale).

One honest framing for the interview: you're a backend/distributed-systems engineer who is new to scraping specifically — so anchor every scraping concept to something you already do (event loops, idempotent writes, unique keys, 12-factor config, plugin architectures). That's not papering over a gap; it's showing you understand the fundamentals underneath the tool.
