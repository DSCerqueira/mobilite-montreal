"""
bronze.py — landing zone. Nothing is transformed here; everything is recorded.

  register_file(path)        -> hashes the file, detects its schema era from the header, writes a
                                manifest document to Mongo `file_manifest` (idempotent on sha256)
  fetch_weather(year, month) -> calls Open-Meteo's archive API for Montréal, saves the raw JSON
                                response to data/bronze/weather/ AND to Mongo `weather_raw`
  load_weather_file(path)    -> same, for a JSON file already on disk (sample data, re-runs)
  log_run(...)               -> Mongo `pipeline_runs`: one document per step, with status and counts
"""
from __future__ import annotations

import hashlib
import json
from datetime import datetime, timezone
from pathlib import Path

import pandas as pd

from . import config
from .schema_registry import detect_era, SchemaDriftError
from .storage import bronze_db, json_safe

OPEN_METEO = "https://archive-api.open-meteo.com/v1/archive"
WEATHER_VARS = ["temperature_2m", "precipitation", "rain", "snowfall", "wind_speed_10m", "relative_humidity_2m"]


def sha256(path: Path) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def register_file(path: Path, kind: str = "rides") -> dict:
    """Record a raw file in the manifest. Re-registering the same bytes is a no-op (idempotent)."""
    db = bronze_db()
    digest = sha256(path)
    existing = db["file_manifest"].find_one({"sha256": digest})
    if existing:
        return existing
    header = pd.read_csv(path, nrows=0).columns.tolist()
    try:
        era = detect_era(header) if kind == "rides" else "stations"
    except SchemaDriftError:
        era = "UNKNOWN"
    doc = {
        "file_name": path.name, "path": str(path.relative_to(config.ROOT)) if config.ROOT in path.parents else str(path),
        "kind": kind, "sha256": digest, "size_bytes": path.stat().st_size,
        "columns": header, "schema_era": era, "registered_at": datetime.now(timezone.utc).isoformat(),
        "processed": False,
    }
    db["file_manifest"].insert_one(doc)
    if era == "UNKNOWN":
        raise SchemaDriftError(f"{path.name}: header {header} matches no registered era. Register the new era in schema_registry.py before processing.")
    return doc


def mark_processed(sha: str, rows_in: int, rows_out: int) -> None:
    bronze_db()["file_manifest"].update_one({"sha256": sha}, {"$set": {"processed": True, "rows_in": rows_in, "rows_out": rows_out,
                                                                     "processed_at": datetime.now(timezone.utc).isoformat()}})


def weather_path(year: int, month: int) -> Path:
    return config.BRONZE / "weather" / f"open-meteo_{year}-{month:02d}.json"


def fetch_weather(year: int, month: int, force: bool = False) -> dict:
    """Open-Meteo archive, hourly, Montréal, one calendar month. Raw JSON kept exactly as returned."""
    import requests
    out = weather_path(year, month)
    if out.exists() and not force:
        return load_weather_file(out)
    start = f"{year}-{month:02d}-01"
    end = (pd.Timestamp(start) + pd.offsets.MonthEnd(0)).strftime("%Y-%m-%d")
    params = {"latitude": config.MTL_LAT, "longitude": config.MTL_LON, "start_date": start, "end_date": end,
              "hourly": ",".join(WEATHER_VARS), "timezone": config.TZ}
    r = requests.get(OPEN_METEO, params=params, timeout=60)
    r.raise_for_status()
    payload = r.json()
    payload["_request"] = {"url": r.url, "fetched_at": datetime.now(timezone.utc).isoformat()}
    out.write_text(json.dumps(payload), encoding="utf-8")
    return load_weather_file(out)


def load_weather_file(path: Path) -> dict:
    """Store a raw Open-Meteo response in Mongo `weather_raw`, keyed by (year, month). Idempotent."""
    payload = json.loads(Path(path).read_text(encoding="utf-8"))
    times = payload.get("hourly", {}).get("time", [])
    if not times:
        raise ValueError(f"{path}: no hourly data in payload")
    year, month = int(times[0][:4]), int(times[0][5:7])
    db = bronze_db()
    doc = {"year": year, "month": month, "file_name": Path(path).name, "n_hours": len(times),
           "variables": [k for k in payload["hourly"] if k != "time"], "payload": payload,
           "loaded_at": datetime.now(timezone.utc).isoformat()}
    db["weather_raw"].update_one({"year": year, "month": month}, {"$set": json_safe(doc)}, upsert=True)
    return doc


def log_run(step: str, status: str, **info) -> None:
    bronze_db()["pipeline_runs"].insert_one(json_safe({"step": step, "status": status, "at": datetime.now(timezone.utc).isoformat(), **info}))
