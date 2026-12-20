"""
silver.py — bronze → silver. Uniform schema, de-duplicated, validated, written as parquet
partitioned by season/month (data/silver/rides/season=YYYY/month=MM/<source>.parquet).

Quality gates (pandera) run on every chunk; a failing gate raises and the run stops.
Soft checks (null shares, outlier rates) are recorded, not fatal — thresholds in GATES.
"""
from __future__ import annotations

import json
import shutil
import sqlite3
from contextlib import ExitStack, closing
from pathlib import Path
from tempfile import NamedTemporaryFile, TemporaryDirectory

import numpy as np
import pandas as pd
import pandera.pandas as pa
import pyarrow as arrow
import pyarrow.parquet as pq

from . import config
from .bronze import register_file, mark_processed, log_run
from .schema_registry import to_silver, read_stations
from .storage import bronze_db

CHUNK = 250_000

GATES = {
    "max_duration_sec": 7_200,     # BIXI open data excludes > 2 h
    "min_duration_sec": 60,        # and < 1 min
    "max_null_share_end": 0.02,    # rides with no end station (bike not docked)
    "max_dup_share": 0.05,         # exact duplicates across files
    "lat_range": (45.3, 45.8), "lon_range": (-74.1, -73.3),
}

RideSchema = pa.DataFrameSchema({
    "ride_id": pa.Column(str, nullable=False),
    "season": pa.Column("Int64", pa.Check.between(2014, 2035)),
    "month": pa.Column("Int64", pa.Check.between(1, 12)),
    "start_ts": pa.Column(pd.DatetimeTZDtype(tz=config.TZ), nullable=False),
    "end_ts": pa.Column(pd.DatetimeTZDtype(tz=config.TZ), nullable=True),
    "duration_sec": pa.Column(float, pa.Check.between(GATES["min_duration_sec"], GATES["max_duration_sec"]), nullable=True),
    "start_station_key": pa.Column(str, nullable=False),
    "end_station_key": pa.Column(str, nullable=True),
    "start_lat": pa.Column(float, pa.Check.between(*GATES["lat_range"]), nullable=True),
    "start_lon": pa.Column(float, pa.Check.between(*GATES["lon_range"]), nullable=True),
    "end_lat": pa.Column(float, pa.Check.between(*GATES["lat_range"]), nullable=True),
    "end_lon": pa.Column(float, pa.Check.between(*GATES["lon_range"]), nullable=True),
    "is_member": pa.Column(float, pa.Check.isin([0.0, 1.0]), nullable=True),
    "source_file": pa.Column(str), "schema_era": pa.Column(str),
}, coerce=True, strict=True)


class QualityGateError(Exception):
    pass


def _clean(df: pd.DataFrame) -> tuple[pd.DataFrame, dict]:
    """Repairs that are *decisions*, each counted so the cleaning log is automatic."""
    n0 = len(df); log = {"rows_in": n0}
    # 1. timestamps that could not be parsed
    bad_ts = df["start_ts"].isna(); log["unparseable_start_ts"] = int(bad_ts.sum()); df = df[~bad_ts]
    # 2. end before start → impossible; drop
    neg = df["end_ts"].notna() & (df["end_ts"] < df["start_ts"]); log["end_before_start"] = int(neg.sum()); df = df[~neg]
    # 3. duration outside BIXI's published range → drop (the official files already apply it; files from other sources may not)
    out = df["duration_sec"].notna() & ~df["duration_sec"].between(GATES["min_duration_sec"], GATES["max_duration_sec"])
    log["duration_out_of_range"] = int(out.sum()); df = df[~out]
    missing_start = df["start_station_key"].isna()
    log["missing_start_station"] = int(missing_start.sum()); df = df[~missing_start]
    # 4. swapped lat/lon (a longitude in the latitude column): fix, don't drop
    for side in ("start", "end"):
        sw = df[f"{side}_lat"].between(*GATES["lon_range"]) & df[f"{side}_lon"].between(*GATES["lat_range"])
        log[f"{side}_latlon_swapped"] = int(sw.sum())
        if sw.any():
            lat = df.loc[sw, f"{side}_lon"].values; lon = df.loc[sw, f"{side}_lat"].values
            df.loc[sw, f"{side}_lat"] = lat; df.loc[sw, f"{side}_lon"] = lon
    # 5. coordinates outside Montréal → set to null (keep the ride)
    for side in ("start", "end"):
        bad = df[f"{side}_lat"].notna() & ~(df[f"{side}_lat"].between(*GATES["lat_range"]) & df[f"{side}_lon"].between(*GATES["lon_range"]))
        log[f"{side}_coords_outside_mtl_nulled"] = int(bad.sum()); df.loc[bad, [f"{side}_lat", f"{side}_lon"]] = np.nan
    # 6. missing end station (bike never docked)
    log["missing_end_station"] = int(df["end_station_key"].isna().sum() + (df["end_station_key"] == "name:None").sum())
    df.loc[df["end_station_key"] == "name:None", "end_station_key"] = None
    # 7. exact duplicates (same ride_id) within the chunk
    d = df.duplicated("ride_id"); log["duplicates_in_file"] = int(d.sum()); df = df[~d]
    log["rows_out"] = len(df)
    return df, log


def _soft_gates(log: dict, n_in: int) -> list[str]:
    warnings = []
    if n_in and log["duplicates_in_file"] / n_in > GATES["max_dup_share"]:
        warnings.append(f"duplicate share {log['duplicates_in_file']/n_in:.1%} > {GATES['max_dup_share']:.0%}")
    if n_in and log["missing_end_station"] / n_in > GATES["max_null_share_end"]:
        warnings.append(f"missing end station {log['missing_end_station']/n_in:.1%} > {GATES['max_null_share_end']:.0%}")
    return warnings


def _publish_parquet(source: Path, destination: Path) -> None:
    if config.ETL_TEMP_DIR is None:
        source.replace(destination)
        return
    temporary = None
    try:
        with NamedTemporaryFile(mode="wb", prefix=".parquet-", suffix=".tmp",
                                dir=destination.parent, delete=False) as target:
            temporary = Path(target.name)
            with source.open("rb") as staged:
                shutil.copyfileobj(staged, target)
        temporary.replace(destination)
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def process_rides_file(path: Path, stations_path: Path | None = None) -> dict:
    """Clean one raw rides file in chunks and replace its parquet partitions."""
    manifest = register_file(path, "rides")
    era = manifest["schema_era"]
    stations = read_stations(stations_path) if stations_path else None
    if stations_path:
        register_file(stations_path, "stations")
    total_in = total_out = 0; agg_log = {}
    rides_dir = config.SILVER / "rides"
    rides_dir.mkdir(parents=True, exist_ok=True)
    schema = arrow.schema([
        ("ride_id", arrow.string()), ("season", arrow.int64()), ("month", arrow.int64()),
        ("start_ts", arrow.timestamp("ns", tz=config.TZ)), ("end_ts", arrow.timestamp("ns", tz=config.TZ)),
        ("duration_sec", arrow.float64()), ("start_station_key", arrow.string()), ("end_station_key", arrow.string()),
        ("start_lat", arrow.float64()), ("start_lon", arrow.float64()),
        ("end_lat", arrow.float64()), ("end_lon", arrow.float64()),
        ("is_member", arrow.float64()), ("source_file", arrow.string()), ("schema_era", arrow.string()),
    ])
    written = []
    with TemporaryDirectory(prefix=".rides-staging-", dir=config.staging_dir(rides_dir)) as temporary:
        staging = Path(temporary)
        staged = {}
        with closing(sqlite3.connect(staging / "seen.sqlite")) as db, ExitStack() as writers:
            db.execute("CREATE TABLE seen (ride_id TEXT PRIMARY KEY) WITHOUT ROWID")
            db.execute("CREATE TEMP TABLE chunk_ids (ride_id TEXT PRIMARY KEY, position INTEGER NOT NULL) WITHOUT ROWID")
            for chunk in pd.read_csv(path, chunksize=CHUNK, low_memory=False):
                s = to_silver(chunk, era, path.name, stations)
                s, log = _clean(s)
                for k, v in log.items():
                    agg_log[k] = agg_log.get(k, 0) + v
                RideSchema.validate(s, lazy=False)
                total_in += len(chunk)

                with db:
                    db.execute("DELETE FROM chunk_ids")
                    db.executemany(
                        "INSERT INTO chunk_ids (ride_id, position) VALUES (?, ?)",
                        ((ride_id, position) for position, ride_id in enumerate(s["ride_id"])),
                    )
                    duplicates = [row[0] for row in db.execute(
                        "SELECT chunk_ids.position FROM chunk_ids JOIN seen USING (ride_id)"
                    )]
                    db.execute("INSERT OR IGNORE INTO seen SELECT ride_id FROM chunk_ids")

                if duplicates:
                    keep = np.ones(len(s), dtype=bool)
                    keep[duplicates] = False
                    s = s.iloc[keep]
                    agg_log["duplicates_in_file"] += len(duplicates)
                total_out += len(s)
                for (season, month), group in s.groupby(["season", "month"]):
                    key = (int(season), int(month))
                    if key not in staged:
                        staged_path = staging / f"{key[0]}-{key[1]:02d}.parquet"
                        writer = writers.enter_context(pq.ParquetWriter(staged_path, schema))
                        staged[key] = (staged_path, writer)
                    table = arrow.Table.from_pandas(group, schema=schema, preserve_index=False)
                    staged[key][1].write_table(table)

        # Do not replace existing output until every input chunk has passed validation.
        for (season, month), (staged_path, _) in sorted(staged.items()):
            pdir = rides_dir / f"season={season}" / f"month={month:02d}"
            pdir.mkdir(parents=True, exist_ok=True)
            out = pdir / f"{path.stem}.parquet"
            _publish_parquet(staged_path, out)
            written.append(str(out.relative_to(config.ROOT)))

    if "rows_out" in agg_log:
        agg_log["rows_out"] = total_out
    warnings = _soft_gates(agg_log, total_in)
    mark_processed(manifest["sha256"], total_in, total_out)
    result = {"file": path.name, "schema_era": era, "rows_in": total_in, "rows_out": total_out, "cleaning_log": agg_log,
              "warnings": warnings, "partitions": written}
    bronze_db()["dq_results"].insert_one({"stage": "silver", **result})
    log_run("silver.rides", "warning" if warnings else "ok", file=path.name, rows_in=total_in, rows_out=total_out, warnings=warnings)
    return result


# ------------------------------------------------------------------ weather bronze → silver
WeatherSchema = pa.DataFrameSchema({
    "ts": pa.Column(pd.DatetimeTZDtype(tz=config.TZ), nullable=False, unique=True),
    "temp_c": pa.Column(float, pa.Check.between(-45, 45), nullable=True),
    "precip_mm": pa.Column(float, pa.Check.ge(0), nullable=True),
    "rain_mm": pa.Column(float, pa.Check.ge(0), nullable=True),
    "snow_cm": pa.Column(float, pa.Check.ge(0), nullable=True),
    "wind_kmh": pa.Column(float, pa.Check.between(0, 200), nullable=True),
    "humidity_pct": pa.Column(float, pa.Check.between(0, 100), nullable=True),
}, coerce=True)


def process_weather(year: int, month: int) -> dict:
    """Mongo weather_raw document → tidy hourly parquet (one row per hour, gaps filled with NaN)."""
    weather = bronze_db()["weather_raw"]
    doc = weather.find_one({"year": year, "month": month})
    if not doc:
        raise FileNotFoundError(f"no weather_raw document for {year}-{month:02d}; run bronze.fetch_weather first")
    start = pd.Timestamp(year=year, month=month, day=1, tz=config.TZ)
    end = start + pd.DateOffset(months=1)
    documents = [(doc, False)]
    missing_neighbors = []
    for boundary in (start - pd.DateOffset(months=1), end):
        neighbor = weather.find_one({"year": boundary.year, "month": boundary.month})
        if neighbor:
            documents.append((neighbor, True))
        else:
            missing_neighbors.append(f"{boundary.year}-{boundary.month:02d}")

    frames = []
    for source, adjacent in documents:
        payload = source["payload"]
        offset = payload["utc_offset_seconds"]
        if isinstance(offset, bool) or not isinstance(offset, int) or not -86400 < offset < 86400:
            raise ValueError(f"invalid Open-Meteo utc_offset_seconds: {offset!r}")
        h = payload["hourly"]
        # ISO labels are expressed using the response's fixed offset, not DST-aware wall time.
        times = pd.to_datetime(h["time"], format="%Y-%m-%dT%H:%M", errors="raise")
        if times.isna().any():
            raise ValueError("weather response contains a missing timestamp")
        times = (times.tz_localize("UTC") - pd.Timedelta(seconds=offset)).tz_convert(config.TZ)
        if ((times.minute != 0) | (times.second != 0)).any():
            raise ValueError("weather timestamps do not align with Toronto hourly boundaries")
        frame = pd.DataFrame({"ts": times, "temp_c": h["temperature_2m"], "precip_mm": h["precipitation"],
                              "rain_mm": h["rain"], "snow_cm": h["snowfall"], "wind_kmh": h["wind_speed_10m"],
                              "humidity_pct": h["relative_humidity_2m"], "adjacent": adjacent})
        frames.append(frame[(frame["ts"] >= start) & (frame["ts"] < end)])

    df = pd.concat(frames, ignore_index=True)
    log = {"rows_in": len(doc["payload"]["hourly"]["time"]), "missing_adjacent_months": missing_neighbors}
    duplicates = df.duplicated("ts")
    log["duplicate_hours"] = int(duplicates.sum())
    values = ["temp_c", "precip_mm", "rain_mm", "snow_cm", "wind_kmh", "humidity_pct"]
    first = df.drop_duplicates("ts").set_index("ts")[values]
    repeated = df.loc[duplicates].set_index("ts")[values]
    original = first.reindex(repeated.index)
    log["conflicting_overlap_hours"] = int((~(repeated.eq(original) | (repeated.isna() & original.isna()))).any(axis=1).sum())
    df = df.drop_duplicates("ts")
    log["adjacent_hours_used"] = int(df["adjacent"].sum())
    df = df.drop(columns="adjacent")
    full = pd.date_range(start, end, freq="h", inclusive="left")
    log["missing_hours_filled_nan"] = int((~full.isin(df["ts"])).sum())
    df = df.set_index("ts").reindex(full).rename_axis("ts").reset_index()
    for c in values:
        df[c] = pd.to_numeric(df[c], errors="coerce")
    WeatherSchema.validate(df)
    out = config.SILVER / "weather" / f"weather_{year}-{month:02d}.parquet"; df.to_parquet(out, index=False)
    log["rows_out"] = len(df)
    res = {"year": year, "month": month, "cleaning_log": log, "partition": str(out.relative_to(config.ROOT))}
    bronze_db()["dq_results"].insert_one({"stage": "silver_weather", **res})
    log_run("silver.weather", "warning" if log["conflicting_overlap_hours"] else "ok", **res)
    return res


def read_silver_rides(seasons: list[int] | None = None) -> pd.DataFrame:
    files = sorted((config.SILVER / "rides").rglob("*.parquet"))
    if seasons:
        files = [f for f in files if any(f"season={s}" in str(f) for s in seasons)]
    if not files:
        return pd.DataFrame(columns=config.SILVER_COLUMNS)
    df = pd.concat([pd.read_parquet(f) for f in files], ignore_index=True)
    # the same ride can appear in two source files (overlapping extracts): keep one, count it
    n_dup = int(df.duplicated("ride_id").sum())
    if n_dup:
        bronze_db()["dq_results"].insert_one({"stage": "silver_read", "seasons": seasons, "cross_file_duplicates_dropped": n_dup,
                                              "note": "same ride_id in two source files (overlapping extracts)"})
    return df.drop_duplicates("ride_id")


def read_silver_weather() -> pd.DataFrame:
    files = sorted((config.SILVER / "weather").glob("*.parquet"))
    return pd.concat([pd.read_parquet(f) for f in files], ignore_index=True).drop_duplicates("ts") if files else pd.DataFrame()
