"""
GeoPulse central configuration.

All paths are resolved relative to the project root; all service endpoints are
read from environment variables (optionally loaded from a local `.env` file).
"""

from __future__ import annotations

import os
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parents[1]

try:  # optional: python-dotenv
    from dotenv import load_dotenv

    load_dotenv(PROJECT_ROOT / ".env")
except Exception:  # pragma: no cover - dotenv is optional
    pass


def _env(name: str, default: str) -> str:
    return os.environ.get(name, default)


# ---------------------------------------------------------------- directories
DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = DATA_DIR / "raw"
PROCESSED_DIR = DATA_DIR / "processed"
REFERENCE_DIR = DATA_DIR / "reference"

OUTPUTS_DIR = PROJECT_ROOT / "outputs"
REPORTS_DIR = OUTPUTS_DIR / "reports"
TABLES_DIR = OUTPUTS_DIR / "tables"
FIGURES_DIR = OUTPUTS_DIR / "figures"
LOGS_DIR = OUTPUTS_DIR / "logs"
STREAMING_DIR = OUTPUTS_DIR / "streaming"
RUNTIME_DIR = OUTPUTS_DIR / "runtime"   # PID files and service heartbeats

# ---------------------------------------------------------------- raw inputs
RAW_FILES = {
    "city_day": "city_day.csv",
    "city_hour": "city_hour.csv",
    "station_day": "station_day.csv",
    "station_hour": "station_hour.csv",
    "stations": "stations.csv",
}
# Optional, user-supplied genuine station coordinates (see data/raw/README.md)
STATION_COORDINATES_FILE = RAW_DIR / "station_coordinates.csv"
# Committed, cited city reference points (built by src/spatial/build_city_reference.py)
CITY_REFERENCE_FILE = REFERENCE_DIR / "city_reference_points.csv"

# ---------------------------------------------------------------- processed outputs
CITY_DAY_PARQUET = PROCESSED_DIR / "city_day.parquet"
CITY_DAY_CSV = PROCESSED_DIR / "city_day_clean.csv"        # plain-text copy used by the Spark RDD demo
CITY_HOUR_PARQUET = PROCESSED_DIR / "city_hour.parquet"
STATION_DAY_PARQUET = PROCESSED_DIR / "station_day.parquet"
STATION_HOUR_DIR = PROCESSED_DIR / "station_hour"          # partitioned by year
STATIONS_PARQUET = PROCESSED_DIR / "stations.parquet"
REPLAY_EVENTS_JSONL = PROCESSED_DIR / "replay_events_sample.jsonl"
TRAFFIC_METRO_RAW = RAW_DIR / "Metro_Interstate_Traffic_Volume.csv.gz"
TRAFFIC_METRO_PARQUET = PROCESSED_DIR / "traffic_metro_interstate.parquet"
TRAFFIC_BLR_RAW = RAW_DIR / "Bangalore_Traffic_Dataset.csv"
TRAFFIC_BLR_PARQUET = PROCESSED_DIR / "traffic_bangalore.parquet"

# ---------------------------------------------------------------- time
# CPCB readings are recorded in Indian Standard Time; the CSVs carry no offset.
SOURCE_TIMEZONE = "Asia/Kolkata"
SOURCE_UTC_OFFSET = "+05:30"

# ---------------------------------------------------------------- services
KAFKA_BOOTSTRAP_SERVERS = _env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
KAFKA_TOPIC = _env("KAFKA_TOPIC", "geopulse-air-quality")
REPLAY_INTERVAL_SECONDS = float(_env("REPLAY_INTERVAL_SECONDS", "0.2"))

HBASE_HOST = _env("HBASE_HOST", "localhost")
HBASE_THRIFT_PORT = int(_env("HBASE_THRIFT_PORT", "9090"))
HBASE_TABLE = _env("HBASE_TABLE", "air_quality")

# Name of the Docker Compose service used to run Spark jobs
SPARK_COMPOSE_SERVICE = _env("SPARK_COMPOSE_SERVICE", "spark")

# ---------------------------------------------------------------- spatial
BASEMAP_STYLE = _env(
    "BASEMAP_STYLE", "https://basemaps.cartocdn.com/gl/dark-matter-nolabels-gl-style/style.json"
)


# ================================================================ smart-city backend
CONFIG_DIR = PROJECT_ROOT / "config"
DATASETS_FILE = CONFIG_DIR / "datasets.yaml"
ALERT_RULES_FILE = CONFIG_DIR / "alert_rules.yaml"

# Local data lake mirror (raw / clean / rejected / review / curated zones). The same
# layout is uploaded to MinIO (S3) when the `core` services are running.
LAKE_DIR = DATA_DIR / "lake"
LAKE_ZONES = ("raw", "clean", "rejected", "review", "curated")
MODELS_DIR = OUTPUTS_DIR / "models"
BENCHMARKS_DIR = OUTPUTS_DIR / "benchmarks"

# City under analysis (real public data for New York City)
CITY_NAME = _env("CITY_NAME", "New York City")
CITY_TIMEZONE = _env("CITY_TIMEZONE", "America/New_York")
# lon_min, lat_min, lon_max, lat_max - generous NYC envelope used for coordinate validation
CITY_BBOX = tuple(float(x) for x in _env("CITY_BBOX", "-74.27,40.48,-73.68,40.93").split(","))
SPATIAL_SRID = 4326

# PostgreSQL / PostGIS
POSTGRES_HOST = _env("POSTGRES_HOST", "localhost")
POSTGRES_PORT = int(_env("POSTGRES_PORT", "5432"))
POSTGRES_DB = _env("POSTGRES_DB", "geopulse")
POSTGRES_USER = _env("POSTGRES_USER", "geopulse")
POSTGRES_PASSWORD = _env("POSTGRES_PASSWORD", "geopulse_dev")   # local dev default; override in .env
POSTGRES_STATEMENT_TIMEOUT_MS = int(_env("POSTGRES_STATEMENT_TIMEOUT_MS", "30000"))


def postgres_dsn(host: str | None = None) -> str:
    return (f"host={host or POSTGRES_HOST} port={POSTGRES_PORT} dbname={POSTGRES_DB} "
            f"user={POSTGRES_USER} password={POSTGRES_PASSWORD} connect_timeout=5 "
            f"application_name=geopulse")


# MinIO (S3-compatible object storage)
S3_ENDPOINT = _env("S3_ENDPOINT", "http://localhost:9000")
S3_ACCESS_KEY = _env("S3_ACCESS_KEY", "geopulse")
S3_SECRET_KEY = _env("S3_SECRET_KEY", "geopulse_dev_secret")      # local dev default; override in .env
S3_BUCKET = _env("S3_BUCKET", "geopulse-lake")
S3_REGION = _env("S3_REGION", "us-east-1")

# Streaming topics for the smart-city simulator
CITY_TOPICS = {
    "incident": _env("TOPIC_INCIDENTS", "city-incidents"),
    "pollution": _env("TOPIC_POLLUTION", "city-pollution"),
    "weather": _env("TOPIC_WEATHER", "city-weather"),
}

# Optional services
OSRM_URL = _env("OSRM_URL", "http://localhost:5000")
ANTHROPIC_API_KEY = os.environ.get("ANTHROPIC_API_KEY", "")
ASK_LLM_MODEL = _env("ASK_LLM_MODEL", "claude-haiku-5-5")

# API limits
API_MAX_LIMIT = int(_env("API_MAX_LIMIT", "1000"))
API_DEFAULT_LIMIT = int(_env("API_DEFAULT_LIMIT", "100"))


def ensure_dirs() -> None:
    for d in (RAW_DIR, PROCESSED_DIR, REFERENCE_DIR, REPORTS_DIR, TABLES_DIR,
              FIGURES_DIR, LOGS_DIR, STREAMING_DIR, RUNTIME_DIR, MODELS_DIR, BENCHMARKS_DIR):
        d.mkdir(parents=True, exist_ok=True)
    for zone in LAKE_ZONES:
        (LAKE_DIR / zone).mkdir(parents=True, exist_ok=True)


def rel(path: Path) -> str:
    """Project-relative POSIX path for reports and UI display."""
    try:
        return Path(path).resolve().relative_to(PROJECT_ROOT).as_posix()
    except ValueError:
        return str(path)
