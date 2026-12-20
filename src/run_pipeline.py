"""
run_pipeline.py — the orchestrator. One command, idempotent, re-runnable for any month.

  python -m src.run_pipeline --sample                 # process every file in data/bronze/bixi + weather JSON on disk
  python -m src.run_pipeline --season 2023            # process the 2023 raw files, fetch weather Apr–Nov 2023
  python -m src.run_pipeline --season 2024 --month 6  # one month of weather + the 2024 file(s)
  python -m src.run_pipeline --drift 2021 2023        # drift report only

Steps: bronze (register + weather) → silver (transform, validate, parquet) → gold (marts) → drift.
Exit code 1 on a hard failure (schema drift, quality gate) so a scheduler can alert.
"""
from __future__ import annotations

import argparse
import sys
import time
import traceback
from pathlib import Path

from pymongo.database import Database
from pymongo.errors import PyMongoError
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from . import config
from .bronze import fetch_weather, load_weather_file, log_run
from .silver import process_rides_file, process_weather, QualityGateError
from .gold import load_gold
from .drift import drift_report
from .schema_registry import SchemaDriftError
from .storage import bronze_db, gold_engine


def find_station_file(rides_file: Path) -> Path | None:
    """Pre-2022 files come with a Stations_<year>.csv next to them."""
    year = next((y for y in range(2014, 2022) if str(y) in rides_file.name), None)
    if year is None:
        return None
    for cand in sorted(rides_file.parent.glob("*.csv")):
        if "tation" in cand.name.lower() and str(year) in cand.name:
            return cand
    return None


def rides_files(season: int | None) -> list[Path]:
    root = config.BRONZE / "bixi"
    files = sorted(p for p in root.rglob("*.csv") if "tation" not in p.name.lower())
    if season is not None:
        selected = []
        for path in files:
            first = path.relative_to(root).parts[0]
            if len(first) == 4 and first.isdigit() and first.startswith("20"):
                if first == str(season):
                    selected.append(path)
            elif str(season) in path.name:
                selected.append(path)
        files = selected
    return files


def _require_remote_stores() -> None:
    if not config.MONGODB_URI or not config.DATABASE_URL:
        raise RuntimeError("MONGODB_URI and DATABASE_URL are required")
    mongo = bronze_db()
    if not isinstance(mongo, Database):
        raise RuntimeError("MongoDB is unavailable; local fallback is not permitted")
    try:
        mongo.client.admin.command("ping")
    except PyMongoError as exc:
        raise RuntimeError("MongoDB preflight failed") from exc
    engine = gold_engine()
    if engine.dialect.name != "postgresql":
        raise RuntimeError("PostgreSQL is unavailable; local fallback is not permitted")
    try:
        with engine.connect() as connection:
            connection.execute(text("SELECT 1"))
    except SQLAlchemyError as exc:
        raise RuntimeError("PostgreSQL preflight failed") from exc


def main(argv=None) -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--sample", action="store_true", help="process everything already in data/bronze (no network)")
    ap.add_argument("--season", type=int); ap.add_argument("--month", type=int)
    ap.add_argument("--drift", nargs=2, type=int, metavar=("REF", "CUR"))
    ap.add_argument("--skip-weather", action="store_true")
    ap.add_argument("--require-remote-stores", action="store_true",
                    help="fail before processing if MongoDB or PostgreSQL is unavailable")
    a = ap.parse_args(argv)
    if a.require_remote_stores:
        try:
            _require_remote_stores()
        except RuntimeError as exc:
            print(f"PIPELINE STOPPED: {exc}", file=sys.stderr)
            return 1
    t0 = time.time(); log_run("pipeline", "started", args=vars(a))
    try:
        if a.drift and not (a.sample or a.season):
            print(drift_report(*a.drift).to_string(index=False)); return 0
        # ---- bronze: weather
        if not a.skip_weather:
            if a.sample:
                for f in sorted((config.BRONZE / "weather").glob("*.json")):
                    d = load_weather_file(f); process_weather(d["year"], d["month"])
            else:
                months = [a.month] if a.month else config.SEASON_MONTHS
                for m in months:
                    d = fetch_weather(a.season, m); process_weather(d["year"], d["month"])
        # ---- bronze → silver: rides
        files = rides_files(None if a.sample else a.season)
        if not files:
            print("no rides files found in data/bronze/bixi — run src/download_bixi.py or src/make_sample_data.py"); return 1
        for f in files:
            res = process_rides_file(f, find_station_file(f))
            print(f"silver ← {f.name} [{res['schema_era']}] {res['rows_in']:,} → {res['rows_out']:,} rows; warnings: {res['warnings'] or 'none'}")
        # ---- gold
        counts = load_gold(None if a.sample else [a.season], month=None if a.sample else a.month); print("gold:", counts)
        # ---- drift
        if a.drift:
            print(drift_report(*a.drift).to_string(index=False))
        log_run("pipeline", "ok", seconds=round(time.time() - t0, 1)); print(f"done in {time.time()-t0:.1f}s")
        return 0
    except (SchemaDriftError, QualityGateError) as exc:
        log_run("pipeline", "failed", error=str(exc)); print("PIPELINE STOPPED:", exc); return 1
    except Exception as exc:  # noqa: BLE001
        log_run("pipeline", "failed", error=repr(exc)); traceback.print_exc(); return 1


if __name__ == "__main__":
    sys.exit(main())
