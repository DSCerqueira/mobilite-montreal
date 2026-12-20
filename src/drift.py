"""
drift.py — schema, KPI continuity and distribution drift between Silver seasons.

Distribution metrics use a reproducible uniform sample of deduplicated rides.
PSI < 0.10 is stable, < 0.25 moderate, and >= 0.25 major. KS is informative.
"""
from __future__ import annotations

import sqlite3
from collections import Counter
from contextlib import closing
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from tempfile import TemporaryDirectory

import numpy as np
import pandas as pd
import pyarrow.parquet as pq
from scipy import stats
from sqlalchemy import text

from . import config, storage
from .bronze import log_run
from .gold import _ride_partitions
from .storage import bronze_db, gold_engine, qualify


def psi(ref: np.ndarray, cur: np.ndarray, bins: int | np.ndarray = 10) -> float:
    ref = np.asarray(ref, dtype=float)
    cur = np.asarray(cur, dtype=float)
    if not len(ref) or not len(cur) or not np.isfinite(ref).all() or not np.isfinite(cur).all():
        raise ValueError("PSI requires non-empty finite reference and current values")
    if isinstance(bins, int):
        if bins < 1:
            raise ValueError("PSI requires at least one bin")
        edges = np.unique(np.quantile(ref, np.linspace(0, 1, bins + 1)))
        if len(edges) == 1:
            edges = np.array([-np.inf, edges[0], np.nextafter(edges[0], np.inf), np.inf])
        elif len(edges) == 2:
            edges = np.array([-np.inf, edges[1], np.inf])
        else:
            edges[0], edges[-1] = -np.inf, np.inf
    else:
        edges = np.asarray(bins, dtype=float).copy()
        if len(edges) < 2 or not np.all(np.diff(edges) > 0):
            raise ValueError("PSI bin edges must be strictly increasing")
        edges[0], edges[-1] = -np.inf, np.inf
    r = np.histogram(ref, edges)[0] / len(ref)
    c = np.histogram(cur, edges)[0] / len(cur)
    r = np.clip(r, 1e-6, None)
    c = np.clip(c, 1e-6, None)
    return float(np.sum((c - r) * np.log(c / r)))


def psi_categorical(ref: pd.Series, cur: pd.Series, top: int = 50) -> float:
    ref, cur = ref.dropna(), cur.dropna()
    if ref.empty or cur.empty or top < 1:
        raise ValueError("Categorical PSI requires non-empty values and a positive top count")
    categories = ref.value_counts().head(top).index
    ref_counts, cur_counts = ref.value_counts(), cur.value_counts()
    r = ref_counts.reindex(categories, fill_value=0).to_numpy(dtype=float) / len(ref)
    c = cur_counts.reindex(categories, fill_value=0).to_numpy(dtype=float) / len(cur)
    r = np.append(r, 1 - r.sum())
    c = np.append(c, 1 - c.sum())
    r = np.clip(r, 1e-6, None)
    c = np.clip(c, 1e-6, None)
    return float(np.sum((c - r) * np.log(c / r)))


def level(p: float) -> str:
    return "stable" if p < 0.10 else "moderate" if p < 0.25 else "major"


DRIFT_BATCH = 50_000
DRIFT_COLUMNS = [
    "ride_id", "start_ts", "duration_sec", "is_member", "start_lat",
    "start_station_key", "schema_era",
]


@dataclass
class _SeasonData:
    sample: pd.DataFrame = field(default_factory=pd.DataFrame)
    total: int = 0
    non_null: Counter = field(default_factory=Counter)
    eras: set[str] = field(default_factory=set)
    daily: Counter = field(default_factory=Counter)


def _read_seasons(ref_season: int, cur_season: int, sample: int) -> dict[int, _SeasonData]:
    if not isinstance(sample, int) or isinstance(sample, bool) or sample < 1:
        raise ValueError("sample must be a positive integer")
    partitions = _ride_partitions()
    seasons = sorted({ref_season, cur_season})
    if any(not partitions.get(season) for season in seasons):
        raise RuntimeError(f"need silver data for both seasons {ref_season} and {cur_season}")

    data = {season: _SeasonData() for season in seasons}
    rng = np.random.default_rng(0)
    duplicates = 0
    with TemporaryDirectory(prefix="drift_") as temporary:
        with closing(sqlite3.connect(Path(temporary) / "seen.sqlite")) as db:
            db.execute("PRAGMA cache_size = -32768")
            db.execute("PRAGMA temp_store = FILE")
            db.execute("CREATE TABLE seen (ride_id TEXT PRIMARY KEY) WITHOUT ROWID")
            db.execute("CREATE TEMP TABLE chunk_ids (ride_id TEXT PRIMARY KEY, position INTEGER NOT NULL) WITHOUT ROWID")
            for season in seasons:
                state = data[season]
                for month, files in sorted(partitions[season].items()):
                    for path in files:
                        for batch in pq.ParquetFile(path).iter_batches(batch_size=DRIFT_BATCH, columns=DRIFT_COLUMNS):
                            frame = batch.to_pandas()
                            local = frame["start_ts"].dt.tz_convert(config.TZ)
                            if frame["ride_id"].isna().any() or local.isna().any() or not (
                                (local.dt.year == season) & (local.dt.month == month)
                            ).all():
                                raise ValueError(f"invalid ride IDs or timestamps in partition {path}")
                            before = len(frame)
                            frame = frame.drop_duplicates("ride_id").reset_index(drop=True)
                            with db:
                                db.execute("DELETE FROM chunk_ids")
                                db.executemany(
                                    "INSERT INTO chunk_ids (ride_id, position) VALUES (?, ?)",
                                    ((ride_id, i) for i, ride_id in enumerate(frame["ride_id"])),
                                )
                                repeated = [row[0] for row in db.execute(
                                    "SELECT chunk_ids.position FROM chunk_ids JOIN seen USING (ride_id)"
                                )]
                                db.execute("INSERT OR IGNORE INTO seen SELECT ride_id FROM chunk_ids")
                            if repeated:
                                frame = frame.drop(index=repeated)
                            duplicates += before - len(frame)
                            if frame.empty:
                                continue
                            local = frame["start_ts"].dt.tz_convert(config.TZ)
                            state.total += len(frame)
                            for column in ("is_member", "start_lat", "duration_sec"):
                                state.non_null[column] += int(frame[column].notna().sum())
                            state.eras.update(frame["schema_era"].dropna().unique())
                            state.daily.update(local.dt.date.value_counts().to_dict())
                            frame = frame.drop(columns="ride_id").copy()
                            frame["_sample_priority"] = rng.random(len(frame))
                            state.sample = pd.concat([state.sample, frame], ignore_index=True)
                            if len(state.sample) > sample:
                                state.sample = state.sample.nsmallest(sample, "_sample_priority")
    if any(not data[season].total for season in seasons):
        raise RuntimeError(f"need silver data for both seasons {ref_season} and {cur_season}")
    if duplicates:
        bronze_db()["dq_results"].insert_one({
            "stage": "silver_read", "seasons": [ref_season, cur_season],
            "cross_file_duplicates_dropped": duplicates,
            "note": "duplicate ride_id in Silver batches or files",
        })
    return data


def drift_report(ref_season: int, cur_season: int, sample: int = 200_000) -> pd.DataFrame:
    data = _read_seasons(ref_season, cur_season, sample)
    ref_data, cur_data = data[ref_season], data[cur_season]
    ref, cur = ref_data.sample, cur_data.sample
    rows = []
    now = datetime.now(timezone.utc).isoformat()

    def add(metric, kind, value, detail, flag):
        rows.append({
            "ref_season": ref_season, "cur_season": cur_season, "metric": metric,
            "kind": kind, "value": float(value) if value is not None else None,
            "detail": detail, "flag": flag, "computed_at": now,
        })

    eras_ref, eras_cur = sorted(ref_data.eras), sorted(cur_data.eras)
    add("schema_era", "schema", None, f"{eras_ref} -> {eras_cur}",
        "changed" if eras_ref != eras_cur else "same")
    for col in ("is_member", "start_lat", "duration_sec"):
        nr = ref_data.non_null[col] / ref_data.total
        nc = cur_data.non_null[col] / cur_data.total
        add(f"{col}_availability", "kpi_continuity", nc - nr,
            f"non-null share {nr:.2f} -> {nc:.2f}",
            "broken" if nr > 0.5 > nc or nc > 0.5 > nr else "ok")

    d_ref = ref["duration_sec"].dropna().to_numpy()
    d_cur = cur["duration_sec"].dropna().to_numpy()
    p = psi(d_ref, d_cur)
    ks = stats.ks_2samp(d_ref, d_cur)
    add("duration_sec", "psi", p,
        f"median {np.median(d_ref)/60:.1f} -> {np.median(d_cur)/60:.1f} min; "
        f"KS p={ks.pvalue:.2g}; sampled rides {len(ref)} -> {len(cur)} (seed 0)",
        level(p))
    h_ref = ref["start_ts"].dt.tz_convert(config.TZ).dt.hour.to_numpy()
    h_cur = cur["start_ts"].dt.tz_convert(config.TZ).dt.hour.to_numpy()
    p = psi(h_ref, h_cur)
    add("hour_of_day", "psi", p,
        f"peak hour {np.bincount(h_ref).argmax()} -> {np.bincount(h_cur).argmax()}", level(p))
    ref_stations, cur_stations = ref["start_station_key"], cur["start_station_key"]
    ref_prefixes = set(ref_stations.dropna().str.split(":", n=1).str[0])
    cur_prefixes = set(cur_stations.dropna().str.split(":", n=1).str[0])
    station_detail = f"sample stations {ref_stations.nunique()} -> {cur_stations.nunique()}"
    if ref_prefixes and cur_prefixes and ref_prefixes.isdisjoint(cur_prefixes):
        add("start_station_mix", "psi", None, station_detail + "; station key formats differ", "not_comparable")
    else:
        p = psi_categorical(ref_stations, cur_stations)
        add("start_station_mix", "psi", p, station_detail + "; reference top 50 plus other", level(p))
    wr = ref["start_ts"].dt.tz_convert(config.TZ).dt.day_of_week.to_numpy()
    wc = cur["start_ts"].dt.tz_convert(config.TZ).dt.day_of_week.to_numpy()
    p = psi(wr, wc)
    add("weekday", "psi", p, f"weekend share {np.mean(wr>=5):.2f} -> {np.mean(wc>=5):.2f}", level(p))
    vol_ref = ref_data.total / len(ref_data.daily)
    vol_cur = cur_data.total / len(cur_data.daily)
    add("daily_volume", "level", vol_cur / vol_ref - 1,
        f"mean rides/observed day {vol_ref:.0f} -> {vol_cur:.0f}; days {len(ref_data.daily)} -> {len(cur_data.daily)}",
        "growth" if vol_cur > vol_ref else "decline" if vol_cur < vol_ref else "same")

    rep = pd.DataFrame(rows)
    eng = gold_engine()
    table = qualify("ops.drift_report")
    with eng.begin() as con:
        con.execute(text(f"DELETE FROM {table} WHERE ref_season = :r AND cur_season = :c"),
                    {"r": ref_season, "c": cur_season})
        if storage.IS_SQLITE:
            rep.to_sql("ops_drift_report", con, if_exists="append", index=False)
        else:
            rep.to_sql("drift_report", con, schema="ops", if_exists="append", index=False)
    bronze_db()["drift_reports"].insert_one({
        "ref_season": ref_season, "cur_season": cur_season,
        "rows": rep.to_dict("records"), "at": now,
    })
    log_run("drift", "warning" if rep["flag"].isin(["major", "broken", "changed", "not_comparable"]).any() else "ok",
            ref=ref_season, cur=cur_season)
    return rep
