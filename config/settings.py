"""Central configuration. Values come from environment variables (or a .env file
at the repository root). Secrets are never hard-coded; see config/.env.example."""
from __future__ import annotations

import json
import os
from dataclasses import dataclass, field
from pathlib import Path

try:
    from dotenv import load_dotenv
except ImportError:  # pragma: no cover
    load_dotenv = None

REPO_ROOT = Path(__file__).resolve().parents[1]
CONFIG_DIR = REPO_ROOT / "config"

if load_dotenv is not None:
    load_dotenv(REPO_ROOT / ".env", override=False)


def _env(name: str, default: str | None = None) -> str | None:
    value = os.environ.get(name)
    return value if value not in (None, "") else default


@dataclass(frozen=True)
class Settings:
    mongo_uri: str = field(default_factory=lambda: _env("MONGO_URI", "mongodb://localhost:27017"))
    mongo_db: str = field(default_factory=lambda: _env("MONGO_DB", "cfpb_option6"))

    minio_endpoint: str = field(default_factory=lambda: _env("MINIO_ENDPOINT", "localhost:9000"))
    minio_access_key: str = field(default_factory=lambda: _env("MINIO_ACCESS_KEY", "minioadmin"))
    minio_secret_key: str = field(default_factory=lambda: _env("MINIO_SECRET_KEY", "minioadmin"))
    minio_secure: bool = field(default_factory=lambda: _env("MINIO_SECURE", "false").lower() == "true")
    minio_bucket: str = field(default_factory=lambda: _env("MINIO_BUCKET", "cfpb-lake"))

    lake_local_dir: Path = field(default_factory=lambda: Path(_env("LAKE_LOCAL_DIR", str(REPO_ROOT / "lake"))).resolve())

    full_csv_zip_url: str = field(default_factory=lambda: _env(
        "CFPB_FULL_CSV_ZIP_URL", "https://files.consumerfinance.gov/ccdb/complaints.csv.zip"))
    api_url: str = field(default_factory=lambda: _env(
        "CFPB_API_URL", "https://www.consumerfinance.gov/data-research/consumer-complaints/search/api/v1/"))

    api_page_size: int = field(default_factory=lambda: int(_env("API_PAGE_SIZE", "500")))
    api_timeout_seconds: int = field(default_factory=lambda: int(_env("API_TIMEOUT_SECONDS", "60")))
    api_max_retries: int = field(default_factory=lambda: int(_env("API_MAX_RETRIES", "4")))
    api_overlap_days: int = field(default_factory=lambda: int(_env("API_OVERLAP_DAYS", "30")))
    api_max_window_days: int = field(default_factory=lambda: int(_env("API_MAX_WINDOW_DAYS", "45")))
    schedule_hours: float = field(default_factory=lambda: float(_env("SCHEDULE_HOURS", "12")))

    spark_driver_memory: str = field(default_factory=lambda: _env("SPARK_DRIVER_MEMORY", "4g"))

    option_number: int = 6


def get_settings() -> Settings:
    return Settings()


def load_scope() -> dict:
    with open(CONFIG_DIR / "scope_option6.json", encoding="utf-8") as fh:
        return json.load(fh)


def load_thresholds() -> dict:
    with open(CONFIG_DIR / "quality_thresholds.json", encoding="utf-8") as fh:
        return json.load(fh)["checks"]


# Products requested from the API. Older product names are included so that
# revised historical records can also be picked up.
API_PRODUCTS = [
    "Vehicle loan or lease",
    "Payday loan, title loan, personal loan, or advance loan",
    "Payday loan, title loan, or personal loan",
]
