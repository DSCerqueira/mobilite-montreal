"""
gold.py — silver → gold marts in PostgreSQL (Neon) or SQLite fallback.

Marts (one row per …):
  gold.daily_rides      date            rides, median/mean duration, member share (NULL when the era has no flag),
                                        weather of the day (mean temp, total precip), weekday flag
  gold.hourly_profile   season × hour   share of rides starting at that hour
  gold.station_day      station × date  departures, arrivals (keyed by code: or name: key)
  gold.weather_daily    date            mean/min/max temp, precipitation, rainy-day flag
  ops.schema_registry   file            era, columns, rows in/out (from the manifest)
  ops.dq_results        run × file      cleaning log + warnings
  ops.pipeline_runs     step            status log

Loading is idempotent: every load deletes the partition (season/month) it is about to write.
"""
from __future__ import annotations

import json
import sqlite3
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

import pandas as pd
import pyarrow.parquet as pq
from sqlalchemy import inspect, text

from . import config
from .storage import gold_engine, bronze_db
from .bronze import log_run


def build_daily_rides(rides: pd.DataFrame, weather: pd.DataFrame) -> pd.DataFrame:
    r = rides.copy(); r["date"] = r["start_ts"].dt.tz_convert(config.TZ).dt.date
    g = r.groupby("date").agg(rides=("ride_id", "count"), mean_duration_min=("duration_sec", lambda s: s.mean() / 60),
                              median_duration_min=("duration_sec", lambda s: s.median() / 60),
                              member_share=("is_member", "mean"), schema_era=("schema_era", "first")).reset_index()
    g["date"] = pd.to_datetime(g["date"]); g["season"] = g["date"].dt.year; g["month"] = g["date"].dt.month
    g["is_weekend"] = g["date"].dt.day_of_week >= 5
    if not weather.empty:
        w = weather.copy(); w["date"] = w["ts"].dt.tz_convert(config.TZ).dt.normalize().dt.tz_localize(None)
        wd = w.groupby("date").agg(temp_mean_c=("temp_c", "mean"), temp_max_c=("temp_c", "max"),
                                   precip_mm=("precip_mm", lambda s: s.sum(min_count=1))).reset_index()
        g = g.merge(wd, on="date", how="left")
    else:
        g["temp_mean_c"] = g["temp_max_c"] = g["precip_mm"] = None
    return g[["date", "season", "month", "is_weekend", "rides", "mean_duration_min", "median_duration_min", "member_share", "temp_mean_c", "temp_max_c", "precip_mm", "schema_era"]]


def build_hourly_profile(rides: pd.DataFrame) -> pd.DataFrame:
    r = rides.copy(); r["hour"] = r["start_ts"].dt.tz_convert(config.TZ).dt.hour; r["season"] = r["season"].astype(int)
    g = r.groupby(["season", "hour"]).size().rename("rides").reset_index()
    g["share"] = g["rides"] / g.groupby("season")["rides"].transform("sum")
    return g


def build_station_day(rides: pd.DataFrame) -> pd.DataFrame:
    r = rides.copy(); r["date"] = pd.to_datetime(r["start_ts"].dt.tz_convert(config.TZ).dt.date)
    dep = r.groupby(["date", "start_station_key"]).size().rename("departures").reset_index().rename(columns={"start_station_key": "station_key"})
    arr = r.dropna(subset=["end_station_key"]).groupby(["date", "end_station_key"]).size().rename("arrivals").reset_index().rename(columns={"end_station_key": "station_key"})
    g = dep.merge(arr, on=["date", "station_key"], how="outer").fillna({"departures": 0, "arrivals": 0})
    g["season"] = g["date"].dt.year; g["month"] = g["date"].dt.month
    return g[["date", "season", "month", "station_key", "departures", "arrivals"]]


def build_weather_daily(weather: pd.DataFrame) -> pd.DataFrame:
    if weather.empty:
        return pd.DataFrame()
    w = weather.copy(); w["date"] = w["ts"].dt.tz_convert(config.TZ).dt.normalize().dt.tz_localize(None)
    g = w.groupby("date").agg(temp_mean_c=("temp_c", "mean"), temp_min_c=("temp_c", "min"), temp_max_c=("temp_c", "max"),
                              precip_mm=("precip_mm", lambda s: s.sum(min_count=1)),
                              snow_cm=("snow_cm", lambda s: s.sum(min_count=1)), wind_max_kmh=("wind_kmh", "max"),
                              hours_observed=("temp_c", "count")).reset_index()
    g["rainy_day"] = (g["precip_mm"] >= 1.0).where(g["precip_mm"].notna()).astype("boolean")
    g["season"] = g["date"].dt.year; g["month"] = g["date"].dt.month
    return g


GOLD_BATCH = 50_000
RIDE_COLUMNS = [
    "ride_id", "start_ts", "duration_sec", "is_member",
    "start_station_key", "end_station_key", "schema_era",
]


def _ride_partitions() -> dict[int, dict[int, list[Path]]]:
    partitions: dict[int, dict[int, list[Path]]] = {}
    for path in sorted((config.SILVER / "rides").glob("season=*/month=*/*.parquet")):
        season = int(path.parent.parent.name.removeprefix("season="))
        month = int(path.parent.name.removeprefix("month="))
        if not 1 <= month <= 12:
            raise ValueError(f"invalid ride partition month: {path}")
        partitions.setdefault(season, {}).setdefault(month, []).append(path)
    return partitions


def _stage_season(db: sqlite3.Connection, season: int, partitions: dict[int, list[Path]]) -> None:
    db.execute("PRAGMA cache_size = -32768")
    db.execute("PRAGMA temp_store = FILE")
    db.execute("""CREATE TABLE rides (
        position INTEGER PRIMARY KEY, ride_id TEXT NOT NULL UNIQUE,
        month INTEGER NOT NULL, day TEXT NOT NULL, hour INTEGER NOT NULL,
        duration REAL, member REAL, start_station TEXT NOT NULL,
        end_station TEXT, schema_era TEXT NOT NULL
    )""")
    insert = """INSERT INTO rides
        (ride_id, month, day, hour, duration, member, start_station, end_station, schema_era)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(ride_id) DO NOTHING"""
    for month, files in sorted(partitions.items()):
        for path in files:
            for batch in pq.ParquetFile(path).iter_batches(batch_size=GOLD_BATCH, columns=RIDE_COLUMNS):
                frame = batch.to_pandas()
                local = frame["start_ts"].dt.tz_convert(config.TZ)
                if local.isna().any() or not ((local.dt.year == season) & (local.dt.month == month)).all():
                    raise ValueError(f"ride timestamps do not match partition {path}")
                frame["day"] = local.dt.strftime("%Y-%m-%d")
                frame["hour"] = local.dt.hour
                for column in ("duration_sec", "is_member", "end_station_key"):
                    frame[column] = frame[column].astype(object).where(frame[column].notna(), None)
                columns = ["ride_id", "day", "hour", "duration_sec", "is_member",
                           "start_station_key", "end_station_key", "schema_era"]
                rows = ((ride_id, month, day, int(hour), duration, member, start, end, era)
                        for ride_id, day, hour, duration, member, start, end, era
                        in frame[columns].itertuples(index=False, name=None))
                with db:
                    db.executemany(insert, rows)
    db.execute("CREATE INDEX rides_month_day ON rides(month, day)")
    db.commit()


def _monthly_marts(db: sqlite3.Connection, season: int, month: int) -> dict[str, pd.DataFrame]:
    params = {"month": month}
    daily = pd.read_sql_query("""SELECT r.day AS date, COUNT(*) AS rides,
        AVG(r.duration) / 60.0 AS mean_duration_min, AVG(r.member) AS member_share,
        (SELECT first.schema_era FROM rides first
         WHERE first.month = r.month AND first.day = r.day ORDER BY first.position LIMIT 1) AS schema_era
        FROM rides r WHERE r.month = :month GROUP BY r.day ORDER BY r.day""", db, params=params)
    if daily.empty:
        raise ValueError(f"no rides remain for season {season}, month {month:02d}")
    median = pd.read_sql_query("""SELECT day AS date, AVG(duration) / 60.0 AS median_duration_min
        FROM (SELECT day, duration, ROW_NUMBER() OVER (PARTITION BY day ORDER BY duration) AS rn,
                     COUNT(*) OVER (PARTITION BY day) AS n
              FROM rides WHERE month = :month AND duration IS NOT NULL)
        WHERE rn IN ((n + 1) / 2, (n + 2) / 2) GROUP BY day""", db, params=params)
    if median.empty:
        daily["median_duration_min"] = float("nan")
    else:
        daily = daily.merge(median, on="date", how="left")
    daily["date"] = pd.to_datetime(daily["date"])
    daily["season"] = season; daily["month"] = month
    daily["is_weekend"] = daily["date"].dt.day_of_week >= 5

    weather_path = config.SILVER / "weather" / f"weather_{season}-{month:02d}.parquet"
    if not weather_path.is_file():
        raise FileNotFoundError(f"missing Silver weather partition: {weather_path}")
    weather = pd.read_parquet(weather_path)
    if weather.empty or not ((weather["ts"].dt.tz_convert(config.TZ).dt.year == season) &
                             (weather["ts"].dt.tz_convert(config.TZ).dt.month == month)).all():
        raise ValueError(f"weather timestamps do not match partition {weather_path}")
    weather_daily = build_weather_daily(weather)
    daily = daily.merge(weather_daily[["date", "temp_mean_c", "temp_max_c", "precip_mm"]], on="date", how="left")
    daily = daily[["date", "season", "month", "is_weekend", "rides", "mean_duration_min", "median_duration_min",
                   "member_share", "temp_mean_c", "temp_max_c", "precip_mm", "schema_era"]]

    departures = pd.read_sql_query("""SELECT day AS date, start_station AS station_key, COUNT(*) AS departures
        FROM rides WHERE month = :month GROUP BY day, start_station""", db, params=params)
    arrivals = pd.read_sql_query("""SELECT day AS date, end_station AS station_key, COUNT(*) AS arrivals
        FROM rides WHERE month = :month AND end_station IS NOT NULL GROUP BY day, end_station""", db, params=params)
    station = departures.merge(arrivals, on=["date", "station_key"], how="outer").fillna({"departures": 0, "arrivals": 0})
    station["date"] = pd.to_datetime(station["date"])
    station[["departures", "arrivals"]] = station[["departures", "arrivals"]].astype("int64")
    station["season"] = season; station["month"] = month
    station = station[["date", "season", "month", "station_key", "departures", "arrivals"]]
    return {"daily_rides": daily, "station_day": station, "weather_daily": weather_daily}


def _hourly_mart(db: sqlite3.Connection, season: int) -> pd.DataFrame:
    hourly = pd.read_sql_query("SELECT hour, COUNT(*) AS rides FROM rides GROUP BY hour ORDER BY hour", db)
    if hourly.empty:
        raise ValueError(f"no rides remain for season {season}")
    hourly["season"] = season
    hourly["share"] = hourly["rides"] / hourly["rides"].sum()
    return hourly[["season", "hour", "rides", "share"]]


def _replace(connection, schema: str, name: str, frame: pd.DataFrame, keys: dict) -> int:
    sqlite = connection.dialect.name == "sqlite"
    table = f"{schema}_{name}" if sqlite else name
    target_schema = None if sqlite else schema
    inspector = inspect(connection)
    if not inspector.has_table(table, schema=target_schema):
        if not sqlite:
            raise RuntimeError(f"missing database table {schema}.{name}; apply sql/schema.sql")
        frame.head(0).to_sql(table, connection, if_exists="append", index=False)
    qualified = table if sqlite else f"{schema}.{name}"
    where = " AND ".join(f"{column} = :{column}" for column in keys)
    connection.execute(text(f"DELETE FROM {qualified}" + (f" WHERE {where}" if where else "")), keys)
    if not frame.empty:
        dtype = None if sqlite else {
            column["name"]: column["type"]
            for column in inspector.get_columns(table, schema=target_schema)
            if column["name"] in frame.columns and frame[column["name"]].isna().all()
        }
        frame.to_sql(table, connection, schema=target_schema, if_exists="append", index=False,
                     method="multi", chunksize=100 if sqlite else 1000, dtype=dtype)
    return len(frame)


OPS_FIELDS = {
    "schema_registry": (
        "sha256", "file_name", "path", "kind", "size_bytes", "columns", "schema_era",
        "registered_at", "processed", "rows_in", "rows_out", "processed_at",
        "season", "url", "members", "fetched_at",
    ),
    "dq_results": (
        "stage", "file", "schema_era", "rows_in", "rows_out", "cleaning_log",
        "warnings", "partitions", "year", "month", "partition", "seasons",
        "cross_file_duplicates_dropped", "note",
    ),
}
OPS_JSON_FIELDS = {"columns", "members", "cleaning_log", "warnings", "partitions", "seasons"}


def _ops_records(documents, name: str) -> list[dict]:
    records = []
    seen = set()
    for doc in documents:
        if doc.get("_id") is None or not str(doc["_id"]):
            raise ValueError(f"{name} document is missing _id")
        unknown = set(doc) - set(OPS_FIELDS[name]) - {"_id"}
        if unknown:
            raise ValueError(f"unmapped {name} fields: {sorted(unknown)}")
        record = {"source_doc_id": str(doc["_id"])}
        for field in OPS_FIELDS[name]:
            value = doc.get(field)
            if field in OPS_JSON_FIELDS and value is not None:
                value = json.dumps(value, default=str, allow_nan=False)
            elif isinstance(value, int) and not isinstance(value, bool):
                value = int(value)
            record[field] = value
        key = record["sha256"] if name == "schema_registry" else record["source_doc_id"]
        if not isinstance(key, str) or not key:
            raise ValueError(f"{name} document has an invalid key")
        if key in seen:
            raise ValueError(f"duplicate {name} key: {key}")
        seen.add(key)
        records.append(record)
    return records


def _upsert_ops(connection, records: dict[str, list[dict]]) -> dict:
    counts = {}
    sqlite = connection.dialect.name == "sqlite"
    for name, rows in records.items():
        if not rows:
            continue
        table = f"ops_{name}" if sqlite else name
        schema = None if sqlite else "ops"
        key = "sha256" if name == "schema_registry" else "source_doc_id"
        inspector = inspect(connection)
        if not inspector.has_table(table, schema=schema):
            if not sqlite:
                raise RuntimeError(f"missing database table ops.{name}; apply sql/schema.sql")
            pd.DataFrame(rows).assign(loaded_at=None).head(0).to_sql(
                table, connection, if_exists="append", index=False
            )
            connection.execute(text(f'CREATE UNIQUE INDEX "ux_{table}_{key}" ON "{table}" ("{key}")'))
        existing = {column["name"] for column in inspect(connection).get_columns(table, schema=schema)}
        required = set(rows[0]) | {"loaded_at"}
        if not required <= existing:
            raise RuntimeError(f"ops.{name} needs a provenance migration; missing {sorted(required - existing)}")
        qualified = f'"{table}"' if sqlite else f'"ops"."{table}"'
        columns = list(rows[0])
        names = ", ".join(f'"{column}"' for column in columns)
        values = ", ".join(f":{column}" for column in columns)
        updates = ", ".join(f'"{column}" = EXCLUDED."{column}"' for column in columns if column != key)
        statement = text(
            f'INSERT INTO {qualified} ({names}, "loaded_at") VALUES ({values}, CURRENT_TIMESTAMP) '
            f'ON CONFLICT ("{key}") DO UPDATE SET {updates}, "loaded_at" = CURRENT_TIMESTAMP'
        )
        connection.execute(statement, rows)
        counts[f"ops.{name}"] = len(rows)
    return counts


def _refresh_ops(engine) -> dict:
    db = bronze_db()
    records = {
        "schema_registry": _ops_records(db["file_manifest"].find({}), "schema_registry"),
        "dq_results": _ops_records(db["dq_results"].find({}), "dq_results"),
    }
    with engine.begin() as connection:
        return _upsert_ops(connection, records)


def load_gold(seasons: list[int] | None = None, month: int | None = None) -> dict:
    """Load selected months; recalculate each selected season's complete hourly profile."""
    if month is not None and not 1 <= month <= 12:
        raise ValueError(f"invalid month: {month}")
    partitions = _ride_partitions()
    selected = sorted(set(seasons)) if seasons else sorted(partitions)
    if not selected:
        raise RuntimeError("no silver rides to load")
    for season in selected:
        if season not in partitions:
            raise FileNotFoundError(f"no Silver ride partitions for season {season}")
        if month is not None and month not in partitions[season]:
            raise FileNotFoundError(f"no Silver rides for season {season}, month {month:02d}")
        for current in ([month] if month is not None else sorted(partitions[season])):
            path = config.SILVER / "weather" / f"weather_{season}-{current:02d}.parquet"
            if not path.is_file():
                raise FileNotFoundError(f"missing Silver weather partition: {path}")

    engine = gold_engine()
    counts = {"gold.daily_rides": 0, "gold.hourly_profile": 0, "gold.station_day": 0, "gold.weather_daily": 0}
    rides_dir = config.SILVER / "rides"
    for season in selected:
        with TemporaryDirectory(prefix=".gold-staging-", dir=config.staging_dir(rides_dir)) as temporary:
            staging = Path(temporary)
            with closing(sqlite3.connect(staging / "rides.sqlite")) as db:
                _stage_season(db, season, partitions[season])
                hourly = _hourly_mart(db, season)
                months = [month] if month is not None else sorted(partitions[season])
                for current in months:
                    for name, frame in _monthly_marts(db, season, current).items():
                        frame.to_parquet(staging / f"{current:02d}-{name}.parquet", index=False)
            # Every affected mart for this season is replaced in the same transaction.
            with engine.begin() as connection:
                for current in months:
                    for name in ("daily_rides", "station_day", "weather_daily"):
                        frame = pd.read_parquet(staging / f"{current:02d}-{name}.parquet")
                        counts[f"gold.{name}"] += _replace(connection, "gold", name, frame,
                                                            {"season": season, "month": current})
                counts["gold.hourly_profile"] += _replace(connection, "gold", "hourly_profile", hourly, {"season": season})
    counts.update(_refresh_ops(engine))
    log_run("gold.load", "ok", **counts)
    return counts
