"""Configuration module for SOAR AQS data pipeline.

Loads environment variables, defines data lake paths, and provides utilities for
credential management and date policy enforcement. All paths point to the data lake
(DATAREPO_ROOT), not the code repository.
"""

from __future__ import annotations

import os
from datetime import date
from pathlib import Path

from dotenv import dotenv_values, find_dotenv

from soar.paths import OPS_DIR
from soar.settings import Settings, activate, current

_dotenv_path = find_dotenv(usecwd=True)
if _dotenv_path:
    for _name, _value in dotenv_values(_dotenv_path).items():
        if (
            _name in {"AQS_EMAIL", "AQS_KEY", "STATE_CODE", "ENV_USER", "ENV_KEY", "CENSUS_API_KEY"}
            and _value is not None
        ):
            os.environ.setdefault(_name, _value)

_settings = current()

# EPA AQS API credentials
AQS_EMAIL = os.getenv("AQS_EMAIL")
AQS_KEY = os.getenv("AQS_KEY")

# Envista API credentials
ENV_USER = os.getenv("ENV_USER")
ENV_KEY = os.getenv("ENV_KEY")
ENV_URL = os.getenv("ENV_URL")

# State FIPS code (zero-padded to 2 digits)
STATE = (os.getenv("STATE_CODE") or "").zfill(2)

# Date range for data extraction
# Raw values from environment - use clamped_bdate() for policy-enforced dates
BDATE = _settings.bdate
EDATE = _settings.edate

# Repository policy: no data extraction before 2005-01-01
# Use clamped_bdate() in pipelines to enforce this constraint
_MIN_BDATE = date(2005, 1, 1)
START_YEAR = BDATE.year
END_YEAR = EDATE.year

# Data lake root and layer paths
# All output written to DATAREPO_ROOT data lake, organized by layer and service
ROOT = _settings.output_root
INPUT_ROOT = _settings.input_root

RAW_AQS_MONITORS = INPUT_ROOT / "raw" / "aqs" / "monitors"
RAW_AQS_SAMPLE = INPUT_ROOT / "raw" / "aqs" / "sample"
RAW_AQS_DAILY = INPUT_ROOT / "raw" / "aqs" / "daily"
RAW_AQS_ANNUAL = INPUT_ROOT / "raw" / "aqs" / "annual"
RAW_AQS_QUALIFIERS = INPUT_ROOT / "raw" / "aqs" / "qualifiers"
RAW_ENV_MONITORS = INPUT_ROOT / "raw" / "envista" / "monitors"
RAW_ENV_SAMPLE = INPUT_ROOT / "raw" / "envista" / "sample"
RAW_ENV_DAILY = INPUT_ROOT / "raw" / "envista" / "daily"

TRANS_MONITORS = ROOT / "transform" / "monitors"  # Transformed/curated layer
TRANS_SAMPLE = ROOT / "transform" / "sample"  # Transformed sample data
TRANS_DAILY = ROOT / "transform" / "daily"  # Transformed daily summaries
TRANS_AQI = ROOT / "transform" / "aqi"  # Transformed AQI data

STAGED = ROOT / "staged" / "aqs" / "monitors"  # Staged layer for analytics
CTL_DIR = ROOT / "raw" / "aqs" / "_ctl"  # Control files (circuit breaker health, etc.)

# Parameter definitions
PARAMS_CSV = Path(OPS_DIR / "parameters.csv")
REGIONS_SHP = Path(OPS_DIR / "dimRegions.shp")

#Local path to SharePoint-synced air quality advisory logs.
#Copy of Sharepoint library
ADVISORY_SOURCE_DIR = os.getenv("ADVISORY_SOURCE_DIR")

# Sample extraction mode: "by_state" (default) or "by_site"
# by_state: Fetch all sites at once, memory-efficient streaming
# by_site: Fetch site-by-site, slower but more granular
SAMPLE_MODE = os.getenv("SAMPLE_MODE", "by_state")

# Fallback threshold: if by_state response exceeds this row count, fall back to by_site mode
SAMPLE_FALLBACK_ROW_THRESHOLD = int(
    os.getenv("SAMPLE_FALLBACK_ROW_THRESHOLD", "200000")
)

# Month span for each sampleData/byState request (smaller chunks avoid oversized responses)
SAMPLE_MONTHS_PER_REQUEST = max(
    1, int(os.getenv("SAMPLE_MONTHS_PER_REQUEST", "1"))
)

# HTTP and concurrency tuning for AQS clients
AQS_TIMEOUT = int(os.getenv("AQS_TIMEOUT", "120"))
AQS_RETRIES = int(os.getenv("AQS_RETRIES", "6"))
AQS_BACKOFF_FACTOR = float(os.getenv("AQS_BACKOFF_FACTOR", "1.5"))
AQS_RETRY_MAX_WAIT = int(os.getenv("AQS_RETRY_MAX_WAIT", "60"))
AQS_MIN_DELAY = float(os.getenv("AQS_MIN_DELAY", "0"))
AQS_MAX_RPS = int(os.getenv("AQS_MAX_RPS", "5"))
AQS_SAMPLE_YEAR_WORKERS = max(1, int(os.getenv("AQS_SAMPLE_YEAR_WORKERS", "3")))
AQS_SAMPLE_PARAM_WORKERS = max(1, int(os.getenv("AQS_SAMPLE_PARAM_WORKERS", "3")))
AQS_ANNUAL_YEAR_WORKERS = max(1, int(os.getenv("AQS_ANNUAL_YEAR_WORKERS", "3")))
AQS_DAILY_YEAR_WORKERS = max(1, int(os.getenv("AQS_DAILY_YEAR_WORKERS", "3")))

# Envista retry / circuit defaults
ENV_TIMEOUT = int(os.getenv("ENV_TIMEOUT", "120"))
ENV_RETRIES = int(os.getenv("ENV_RETRIES", "6"))
ENV_BACKOFF_FACTOR = float(os.getenv("ENV_BACKOFF_FACTOR", "1.5"))
ENV_RETRY_MAX_WAIT = int(os.getenv("ENV_RETRY_MAX_WAIT", "60"))
ENV_MIN_DELAY = float(os.getenv("ENV_MIN_DELAY", "0"))
ENV_MAX_RPS = int(os.getenv("ENV_MAX_RPS", "5"))
ENV_WORKERS = max(1, int(os.getenv("ENV_WORKERS", "3")))
ENV_TEST_MODE = os.getenv("ENV_TEST_MODE")

# Envista circuit breaker settings (explicitly exposed)
ENV_CIRCUIT_THRESHOLD = int(os.getenv("ENV_CIRCUIT_THRESHOLD", "5"))
ENV_CIRCUIT_COOLDOWN = int(os.getenv("ENV_CIRCUIT_COOLDOWN", "1800"))


def configure(settings: Settings) -> None:
    """Apply settings before loading a pipeline module."""
    global _settings, ROOT, INPUT_ROOT, BDATE, EDATE, START_YEAR, END_YEAR
    global RAW_AQS_MONITORS, RAW_AQS_SAMPLE, RAW_AQS_DAILY, RAW_AQS_ANNUAL
    global RAW_AQS_QUALIFIERS, RAW_ENV_MONITORS, RAW_ENV_SAMPLE, RAW_ENV_DAILY
    global TRANS_MONITORS, TRANS_SAMPLE, TRANS_DAILY, TRANS_AQI, STAGED, CTL_DIR
    settings.validate_guard()
    activate(settings)
    _settings = settings
    ROOT, INPUT_ROOT = settings.output_root, settings.input_root
    BDATE, EDATE = settings.bdate, settings.edate
    START_YEAR, END_YEAR = BDATE.year, EDATE.year
    RAW_AQS_MONITORS = INPUT_ROOT / "raw" / "aqs" / "monitors"
    RAW_AQS_SAMPLE = INPUT_ROOT / "raw" / "aqs" / "sample"
    RAW_AQS_DAILY = INPUT_ROOT / "raw" / "aqs" / "daily"
    RAW_AQS_ANNUAL = INPUT_ROOT / "raw" / "aqs" / "annual"
    RAW_AQS_QUALIFIERS = INPUT_ROOT / "raw" / "aqs" / "qualifiers"
    RAW_ENV_MONITORS = INPUT_ROOT / "raw" / "envista" / "monitors"
    RAW_ENV_SAMPLE = INPUT_ROOT / "raw" / "envista" / "sample"
    RAW_ENV_DAILY = INPUT_ROOT / "raw" / "envista" / "daily"
    TRANS_MONITORS, TRANS_SAMPLE = ROOT / "transform" / "monitors", ROOT / "transform" / "sample"
    TRANS_DAILY, TRANS_AQI = ROOT / "transform" / "daily", ROOT / "transform" / "aqi"
    STAGED, CTL_DIR = ROOT / "staged" / "aqs" / "monitors", ROOT / "raw" / "aqs" / "_ctl"


def validate_run(*, extract: bool = False) -> None:
    _settings.validate_run(extract=extract)
    _settings.describe()


def ensure_dirs(*paths: Path) -> None:
    """Create directory structures for data lake layers.

    Creates any missing directories in the provided paths. Used during pipeline
    initialization to ensure output directories exist before writing data.

    Args:
        *paths: One or more Path objects to create
    """
    for path in paths:
        path.mkdir(parents=True, exist_ok=True)


def set_aqs_credentials() -> None:
    """Validate and register EPA AQS API credentials with pyaqsapi library.

    Performs input validation on credentials before registering them.
    Lazy-loads pyaqsapi dependency to avoid requiring network libraries at module
    import time. This allows tests and lightweight scripts to import config without
    pulling in requests and other heavy dependencies.

    Raises:
        ValueError: If AQS_EMAIL or AQS_KEY environment variables are missing or invalid
        ImportError: If pyaqsapi package is not installed
    """
    if not AQS_EMAIL or not AQS_KEY:
        raise ValueError("Missing AQS_EMAIL or AQS_KEY in environment")

    # Validate email format
    if "@" not in AQS_EMAIL or "." not in AQS_EMAIL:
        raise ValueError("AQS_EMAIL does not appear to be a valid email address")

    # Validate key format (AQS keys are typically alphanumeric, reasonable length)
    if len(AQS_KEY.strip()) < 10:
        raise ValueError("AQS_KEY appears to be invalid (too short)")

    # Lazy import: only load pyaqsapi when credentials are actually needed
    # This avoids forcing the dependency at module import time
    try:
        from pyaqsapi import aqs_credentials
    except Exception as exc:  # pragma: no cover - helpful runtime message
        raise ImportError(
            "The 'pyaqsapi' package is required to set AQS credentials. "
            "Install it into your environment (pip install pyaqsapi) and ensure its "
            "dependencies such as 'requests' are available."
        ) from exc

    aqs_credentials(AQS_EMAIL, AQS_KEY)


def clamped_bdate() -> date:
    """Return BDATE but clamped to the repository minimum _MIN_BDATE.

    Pipelines should call this helper when deciding which start date to use
    for AQS API requests so historical backfills won't request data earlier
    than 2005-01-01 even if the environment BDATE is set earlier.
    """
    return BDATE if BDATE >= _MIN_BDATE else _MIN_BDATE
