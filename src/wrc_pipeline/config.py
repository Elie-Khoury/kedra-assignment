"""Central configuration — the single source of truth for every tunable value.

WHY a dedicated settings module: requirement "No hardcoded values" plus 12-factor.
Every connection string, bucket name, partition size and politeness knob is read
from the environment (or a local ``.env``) here, so the rest of the code never
reaches for ``os.environ`` and tests can construct ``Settings(...)`` explicitly.
"""

from __future__ import annotations

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """All runtime configuration. Prefixed ``WRC_`` in the environment.

    Example: ``mongo_uri`` is read from ``WRC_MONGO_URI``.
    """

    model_config = SettingsConfigDict(
        env_prefix="WRC_",
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # --- Target site ------------------------------------------------------
    # Kept configurable so the same code can point at a staging mirror or a
    # recorded fixture server without edits.
    search_base_url: str = "https://www.workplacerelations.ie/en/search/"

    # --- MongoDB (metadata store) ----------------------------------------
    mongo_uri: str = "mongodb://localhost:27017"
    mongo_db: str = "wrc"
    landing_collection: str = "landing_decisions"
    transformed_collection: str = "transformed_decisions"

    # --- Object storage (MinIO via the S3 API) ---------------------------
    s3_endpoint_url: str = "http://localhost:9000"
    s3_access_key: str = "minioadmin"
    s3_secret_key: str = "minioadmin"
    s3_region: str = "us-east-1"
    landing_bucket: str = "landing"
    silver_bucket: str = "silver"

    # --- Politeness / performance ----------------------------------------
    # An identifying UA with a contact is the honest posture for a public
    # government database (see ARCHITECTURE.md "robots & politeness").
    user_agent: str = (
        "wrc-research-scraper/0.1 (+https://example.com/contact; take-home assignment)"
    )
    robotstxt_obey: bool = True
    concurrent_requests_per_domain: int = 4
    download_delay: float = 0.5
    download_timeout: int = 45  # guards the far-past-end pages that hang forever
    autothrottle_target_concurrency: float = 2.0
    autothrottle_max_delay: float = 15.0
    retry_times: int = 3

    # --- Pipeline behaviour ----------------------------------------------
    # OFF by default: change-detection (re-fetch + hash-compare) wins, because
    # published decisions CAN be amended and the site exposes no ETag /
    # Last-Modified validator to cheaply detect that. Turn ON to treat known
    # identifiers as immutable and skip the fetch entirely for near-instant
    # re-runs (documented trade-off in DECISIONS.md).
    skip_fetch_if_identifier_seen: bool = False

    # Bodies to scrape, as their site checkbox codes (see models.Body).
    # Configurable so a run can target a subset.
    bodies: list[str] = Field(default_factory=lambda: ["WRC", "LC", "ET", "EAT"])


def get_settings() -> Settings:
    """Construct settings from the environment. Kept a function (not a module
    global) so tests and Scrapy/Dagster processes each build their own."""
    return Settings()
