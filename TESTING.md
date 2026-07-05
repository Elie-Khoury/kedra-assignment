# Testing & Requirements Guide

How to run the pipeline, verify **every** assignment requirement, and **see the
performance/efficiency** properties in action.

---

## 1. Setup (one time)

```bash
docker compose up -d                              # MongoDB + MinIO
python -m venv .venv && source .venv/Scripts/activate   # Linux/macOS: source .venv/bin/activate
pip install -e ".[orchestration,dev]"
cp .env.example .env
```

- MinIO console: <http://localhost:9001> — `minioadmin` / `minioadmin`
- MongoDB: `mongodb://localhost:27017`, database `wrc`

> **Fresh start:** `docker compose down -v && docker compose up -d` wipes all data.

---

## 2. Fast test sequence

```bash
# a. unit tests (offline, ~2s) — parser + transform vs real-site fixtures
pytest

# b. ingest one body / one month (a few minutes; the site is slow)
wrc-scrape --start 2024-01-01 --end 2024-02-01 --bodies WRC

# c. prove idempotency — run (b) again; 0 new records, no re-store
wrc-scrape --start 2024-01-01 --end 2024-02-01 --bodies WRC

# d. transform landing -> silver
wrc-transform --start 2024-01-01 --end 2024-02-01

# e. orchestrate with Dagster
dagster dev -m wrc_pipeline.orchestration.definitions   # UI at http://localhost:3000
```

A tiny helper to inspect state at any point:

```bash
python -c "from wrc_pipeline.config import get_settings as g; from wrc_pipeline.storage.mongo import MongoRepo as M; r=M(g()); print('landing', r.landing.count_documents({}), 'transformed', r.transformed.count_documents({}))"
```

---

## 3. Requirements checklist — what satisfies it & how to verify

### Scraping

| # | Requirement | Where | How to verify |
|---|---|---|---|
| — | **Use Scrapy** | `scrapy_app/spiders/wrc.py` | It's a `scrapy.Spider`; runs via `scrapy`/`CrawlerProcess` |
| 1 | Fastest way without getting blocked | `scrapy_app/settings.py` (AutoThrottle, per-domain cap), `middlewares.py` (Retry-After backoff) | See §4 below |
| 2 | Scrape each body; partition by start/end date | `models.py` `Body`, `partitions.py` | `--bodies WRC,LC,ET,EAT`; logs show one report per `(partition, body)` |
| 3 | start/end inputs, iterate per time-period, `partition_date` on every record | `cli.py`, `partitions.py`, spider | `--start`/`--end`; every Mongo doc has `partition_date`: `db.landing_decisions.findOne()` |
| 4 | Extract metadata (title, description, identifier, date, doc link, partition_date) | spider `parse_listing_rows` + `parse_document` | Inspect a record — all fields present |
| 5 | Store metadata in NoSQL | `storage/mongo.py` | `landing_decisions` collection populated |
| 6 | Download docs to blob storage; PDF/DOC as-is, HTML pages saved as `.html` | `pipelines.py`, `parse_document` | MinIO `landing` bucket has the files; classified by `Content-Type`, not URL |
| 7 | Store path-to-file in the metadata record | `pipelines.py` sets `file_path` | Record's `file_path` = MinIO object key |
| 8 | Compute + store `file_hash` | `documents.py`, `parse_document` | Record's `file_hash` = sha256 of stored bytes |
| 9 | Idempotent (no dup records / no re-download unchanged) | unique `(identifier, file_hash)` index, hash change-detection, `WRC_SKIP_FETCH_IF_IDENTIFIER_SEEN` | §4 "idempotency as performance" |
| 10 | Structured JSON logs (partition, body, found vs scraped, failures w/ url+code, run summary) | `logging.py`, `models.PartitionReport`, spider `closed()` | Every run ends with `partition_report` + `run_summary` JSON lines |

**Verify metadata completeness (requirements 4, 7, 8, 3):**
```bash
python -c "from wrc_pipeline.config import get_settings as g; from wrc_pipeline.storage.mongo import MongoRepo as M; import json; r=M(g()); print(json.dumps(r.landing.find_one({},{'_id':0}), default=str, indent=2)); r.close()"
```
You should see `identifier, title, description, published_date, doc_url, body,
partition_date, file_path, file_hash, content_type, file_ext`.

**Verify the logging contract (requirement 10):** every run's final lines are:
```json
{"event": "partition_report", "partition": "2024-01", "body": "WRC", "records_found": 233, "records_scraped": 233, "records_failed": 0, "failures": []}
{"event": "run_summary", "records_found": 233, "records_scraped": 233, "records_failed": 0, ...}
```
Any document that fails downloads is listed in `failures` as
`{url, status, reason}` — so "scrape N, or N−X with every X logged" holds.

### Infrastructure

| Requirement | Where | Verify |
|---|---|---|
| NoSQL + object storage in Docker | `docker-compose.yml` (mongo + minio) | `docker compose ps` |
| Orchestration, ingest & transform as separate tasks w/ dependency | `orchestration/definitions.py` — two assets, `deps=[landing_decisions]` | Dagster UI shows `landing_decisions → transformed_decisions` |
| No hardcoded values (all config env/file) | `config.py` + `.env.example` | Grep the code — connection strings/buckets/tuning all come from `Settings` |

### Transformation script

| Requirement | Where | Verify |
|---|---|---|
| Given start/end, fetch metadata from Mongo | `transform/run.py` `iter_landing_between` | — |
| PDF/DOC untouched; HTML → relevant content only | `transform/html_clean.py` (`div.content` + `h1.page-title`) | Compare a landing vs silver HTML — nav/footer/cookie bar gone |
| Recompute hash; rename to `identifier.ext`; new bucket + new collection | `transform/run.py` | `silver` bucket has `<identifier>.html`; `transformed_decisions` has new `file_path` + `file_hash` |
| Never touch landing zone | Landing is read-only in transform | `landing_decisions` count unchanged after transform |

```bash
# landing vs silver for one record: chrome stripped, file renamed, hash changed
python -c "
from wrc_pipeline.config import get_settings; from wrc_pipeline.storage.mongo import MongoRepo
import boto3; from botocore.client import Config
s=get_settings(); r=MongoRepo(s)
t=r.transformed.find_one(); l=r.landing.find_one({'identifier':t['identifier']})
c=boto3.client('s3',endpoint_url=s.s3_endpoint_url,aws_access_key_id=s.s3_access_key,aws_secret_access_key=s.s3_secret_key,config=Config(signature_version='s3v4'))
lb=len(c.get_object(Bucket=s.landing_bucket,Key=l['file_path'])['Body'].read())
sb=len(c.get_object(Bucket=s.silver_bucket,Key=t['file_path'])['Body'].read())
print('landing key:', l['file_path'], lb, 'bytes')
print('silver  key:', t['file_path'], sb, 'bytes  (chrome stripped:', sb<lb, ')')
print('hash changed by cleaning:', t['file_hash'] != t['source_file_hash'])
r.close()"
```

### Architecture write-up
`ARCHITECTURE.md` (≤1 page): partition size, retries & rate limiting, dedup
strategy, 50+ sources. `DECISIONS.md` backs every choice with alternatives + why.

---

## 4. Where performance & efficiency show up

The assignment grades understanding of **I/O-bound performance**. Here's what to
look at and the exact commands to see each.

### 4.1 The free throughput dashboard — Scrapy stats

Every crawl dumps a stats block at the end. Run any `wrc-scrape` and look for:

```
'downloader/request_count': 259,
'downloader/response_bytes': 84_000_000,
'downloader/response_status_count/200': 259,
'item_scraped_count': 233,
'elapsed_time_seconds': 163.0,
```

This *is* your throughput measurement: 233 docs / 163s ≈ **86 docs/min**, and
`response_status_count` proves 0 failures/blocks. To make AutoThrottle's
adaptive pacing visible, add `-s AUTOTHROTTLE_DEBUG=True` — you'll see per-response
`conc` (concurrency) and `delay` adjust to the server's latency.

### 4.2 Idempotency **as a performance feature** — "the fastest request is the one you never send"

Run the same window three ways and compare cost:

```bash
# 1) First run — does the real work
wrc-scrape --start 2024-01-01 --end 2024-02-01 --bodies WRC
#    ~163s, ~259 responses, 233 downloads, 233 stored

# 2) Default re-run — re-fetches to hash-compare, but stores NOTHING new
wrc-scrape --start 2024-01-01 --end 2024-02-01 --bodies WRC
#    stats show item_dropped_count: 233 (all "unchanged"), 0 inserts, 0 MinIO writes

# 3) Skip-fetch re-run — doesn't even download
WRC_SKIP_FETCH_IF_IDENTIFIER_SEEN=true wrc-scrape --start 2024-01-01 --end 2024-02-01 --bodies WRC
#    ~18s, ~26 responses (listing only), 0 document downloads
```

The drop from **163s → 18s** and **259 → 26 responses** on an unchanged re-run is
the headline efficiency story: work already done is skipped, not repeated.

### 4.3 Concurrency, not parallelism (I/O-bound)

`CONCURRENT_REQUESTS_PER_DOMAIN=4` + AutoThrottle keeps multiple requests in
flight while staying polite — the win on I/O-bound work. Tune and watch the
effect in the stats' `elapsed_time_seconds`:

```bash
wrc-scrape --start 2024-01-01 --end 2024-02-01 --bodies WRC \
  -s CONCURRENT_REQUESTS_PER_DOMAIN=8 -s AUTOTHROTTLE_DEBUG=True
```

### 4.4 Not repeating work at the storage layer

- **Content-addressed keys** (`{body}/{identifier}/{hash}.{ext}`): identical
  content ⇒ identical key ⇒ storing twice is a no-op.
- **Unique index on `(identifier, file_hash)`**: the dedup lookup is an
  index hit, not a collection scan, and duplicates are impossible at the DB level.
- **Canonicalization** (`documents.py`): strips the site's per-request
  `<!-- Elapsed time -->` comment so unchanged pages hash identically — without
  it, every re-run would wastefully re-store all 233 as "new versions."

### 4.5 Memory stays flat

Documents are hashed and streamed to storage per item (Scrapy's yield-per-item
model), so memory doesn't grow with corpus size — the same footprint at 233
docs or 233,000.

### 4.6 Preview before you pay — discovery mode

Estimate a partition's volume with **zero downloads** before committing:

```bash
wrc-scrape --start 2024-01-01 --end 2024-02-01 --bodies WRC --no-download
#    lists + reports records_found per (partition, body); fetches no documents
```

### 4.7 Storage efficiency in the transform

HTML cleaning drops nav/header/footer: a decision page shrinks
**~33 KB → ~14 KB (≈57%)** in the silver zone, while PDFs pass through
untouched (no wasted re-encoding).

### 4.8 On-the-wire defaults

gzip compression (`COMPRESSION_ENABLED`) and HTTP keep-alive (persistent
connection pool) are on by Scrapy default — fewer bytes and fewer TCP
handshakes, for free.

---

## 5. What "everything works" looks like

- `pytest` → **25 passed**
- Ingest → `run_summary` with `records_found == records_scraped`, `records_failed: 0`
- Re-ingest → **0 new records** (count unchanged); skip-fetch re-run is ~10× faster
- Transform → `transformed` collection + `silver` bucket populated, files renamed
  `identifier.ext`, cleaned HTML smaller than source, landing untouched
- Dagster → `landing_decisions` then `transformed_decisions` materialize green,
  in dependency order
