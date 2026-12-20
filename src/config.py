"""
config.py — one place for paths, environment variables and constants.

Environment (put them in .env at the project root; see .env.example):
  MONGODB_URI   MongoDB Atlas connection string (bronze: manifests, weather JSON, run logs).
                If empty, a local JSONL store under data/bronze/_mongo_fallback/ is used.
  DATABASE_URL  Neon PostgreSQL connection string (gold marts + ops tables).
                If empty, a local SQLite file data/gold.db is used.
  GCS_BUCKET    Optional bucket name; the pipeline does not upload files automatically.
  ETL_TEMP_DIR  Optional local directory for Silver and Gold processing files.
"""
from __future__ import annotations

import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = ROOT / "data"
BRONZE = DATA / "bronze"            # raw files exactly as received (zips, csv, json)
SILVER = DATA / "silver"            # uniform parquet, partitioned by season/month
GOLD_SQLITE = DATA / "gold.db"      # local fallback for Postgres
LOGS = DATA / "logs"

for p in (BRONZE / "bixi", BRONZE / "weather", SILVER / "rides", SILVER / "weather", LOGS):
    p.mkdir(parents=True, exist_ok=True)


def _load_env() -> None:
    env = ROOT / ".env"
    if env.exists():
        for line in env.read_text(encoding="utf-8").splitlines():
            if "=" in line and not line.lstrip().startswith("#"):
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


_load_env()
MONGODB_URI = os.environ.get("MONGODB_URI", "").strip()
DATABASE_URL = os.environ.get("DATABASE_URL", "").strip()
GCS_BUCKET = os.environ.get("GCS_BUCKET", "").strip()
ETL_TEMP_DIR = Path(os.environ["ETL_TEMP_DIR"]) if os.environ.get("ETL_TEMP_DIR", "").strip() else None
MONGO_DB = os.environ.get("MONGO_DB", "mobilite_bronze")


def staging_dir(default: Path) -> Path:
    directory = ETL_TEMP_DIR if ETL_TEMP_DIR is not None else default
    directory.mkdir(parents=True, exist_ok=True)
    return directory


# Montréal — used for the weather API and for timezone handling
MTL_LAT, MTL_LON = 45.5088, -73.5878
TZ = "America/Toronto"

# BIXI operates roughly mid-April to mid-November; seasons are calendar years
SEASON_MONTHS = list(range(4, 12))

# The uniform silver schema every era is mapped to
SILVER_COLUMNS = [
    "ride_id", "season", "month", "start_ts", "end_ts", "duration_sec",
    "start_station_key", "end_station_key", "start_lat", "start_lon", "end_lat", "end_lon",
    "is_member", "source_file", "schema_era",
]
