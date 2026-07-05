# WRC Decisions Scraping Pipeline

An idempotent Scrapy pipeline that scrapes decisions & determinations from the
Irish [Workplace Relations Commission](https://www.workplacerelations.ie/en/search/?advance=true)
(WRC, Labour Court, Equality Tribunal, Employment Appeals Tribunal), stores the
documents in object storage and their metadata in MongoDB, and transforms the
HTML into a cleaned "silver" layer — orchestrated with Dagster over monthly
date partitions.

See **[ARCHITECTURE.md](ARCHITECTURE.md)** for the design write-up and
**[DECISIONS.md](DECISIONS.md)** for every significant choice and its
rationale.

## What it does

- **Ingest** (`landing` zone): for a date range, scrape each body month-by-month,
  download each decision document, hash it, and store the blob (MinIO) + metadata
  (MongoDB). Idempotent: re-running never duplicates records or re-stores
  unchanged files.
- **Transform** (`silver` zone): read landing metadata for a date range, pull each
  file, pass PDFs/DOCs through untouched, extract just the decision content from
  HTML (dropping nav/header/footer), rename every file to `identifier.ext`, and
  write to a new bucket + collection.

## Prerequisites

- **Docker** + Docker Compose (for MongoDB and MinIO)
- **Python 3.10+** (developed on 3.14; Scrapy 2.16)

## Setup

```bash
# 1. Storages (MongoDB + MinIO) in Docker
docker compose up -d

# 2. Python environment
python -m venv .venv
# Windows:  .venv\Scripts\activate       Linux/macOS:  source .venv/bin/activate
pip install -e ".[orchestration,dev]"

# 3. Config (defaults already match docker-compose; copy to customise)
cp .env.example .env
```

MinIO console: <http://localhost:9001> (user/pass `minioadmin`/`minioadmin`).
MongoDB: `mongodb://localhost:27017`, database `wrc`.

## Run

### Scrape (ingest)

```bash
# One body, one month
wrc-scrape --start 2024-01-01 --end 2024-02-01 --bodies WRC

# All four bodies, a quarter (monthly partitioning is automatic)
wrc-scrape --start 2024-01-01 --end 2024-04-01

# Preview volume without downloading anything (discovery mode)
wrc-scrape --start 2024-01-01 --end 2024-02-01 --bodies WRC --no-download
```

Body codes: `WRC`, `LC` (Labour Court), `ET` (Equality Tribunal), `EAT`.
`--end` is exclusive.

### Transform

```bash
wrc-transform --start 2024-01-01 --end 2024-02-01
```

### Orchestrate with Dagster (ingest → transform, per monthly partition)

```bash
dagster dev -m wrc_pipeline.orchestration.definitions
```

Open <http://localhost:3000>, go to the asset graph, and **Materialize** the
`landing_decisions` then `transformed_decisions` assets — pick a monthly
partition (e.g. `2024-01`) or run a backfill across several. `transformed_decisions`
depends on `landing_decisions` for the same partition, so Dagster runs them in
order.

## Tests

```bash
pytest
```

Offline unit tests (no network, no storages needed): the listing parser and
HTML content-extractor run against HTML **saved from the real site** (in
`tests/fixtures/`), plus partition-window logic, content hashing/canonicalization,
and Retry-After backoff.

## Configuration

Every value is environment-driven (prefix `WRC_`); see
[`.env.example`](.env.example) for the full list and
[`src/wrc_pipeline/config.py`](src/wrc_pipeline/config.py) for defaults. Nothing
is hardcoded — connection strings, bucket names, concurrency, retry counts,
politeness delays, and the body set are all configurable.

## Data model

| Store | What | Key |
|---|---|---|
| MongoDB `landing_decisions` | metadata: identifier, title, description, date, doc_url, body, partition_date, file_path, file_hash, content_type | unique `(identifier, file_hash)` |
| MinIO `landing` bucket | raw documents | `{body}/{identifier}/{file_hash}.{ext}` |
| MongoDB `transformed_decisions` | cleaned metadata: new path + recomputed hash | unique `(identifier, file_hash)` |
| MinIO `silver` bucket | cleaned documents | `{identifier}.{ext}` |

## Project layout

```
src/wrc_pipeline/
  config.py            env-driven settings (pydantic-settings)
  models.py            Body enum, DecisionItem, PartitionReport
  partitions.py        month-window generation
  documents.py         canonicalize volatile bytes before hashing
  logging.py           structlog JSON setup
  cli.py               wrc-scrape entrypoint
  scrapy_app/          spider, settings, pipelines, Retry-After middleware
  storage/             MongoRepo + ObjectStore (MinIO via boto3)
  transform/           landing -> silver transformation
  orchestration/       Dagster assets + monthly partitions
```
