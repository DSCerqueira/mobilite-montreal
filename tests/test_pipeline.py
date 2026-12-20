"""
pytest -q   — unit tests on the schema registry and the cleaning rules, plus an end-to-end
smoke test on a tiny synthetic file (no network, no credentials: JSONL + SQLite fallbacks).
"""
import json
from pathlib import Path

import numpy as np
import pandas as pd
import pytest
import pyarrow.parquet as pq
from pandera.errors import SchemaError
from sqlalchemy import Numeric, Text, create_engine, inspect, text

from src import config, drift, gold, run_pipeline, silver
from src.schema_registry import detect_era, to_silver, norm_name, SchemaDriftError
from src.silver import _clean, RideSchema
from src.drift import psi

ROOT = Path(__file__).resolve().parents[1]
GT = ROOT / "tests" / "ground_truth" / "ground_truth_sprint2.json"


def test_detect_eras():
    assert detect_era(["start_date", "start_station_code", "end_date", "end_station_code", "duration_sec", "is_member"]) == "era_a"
    assert detect_era(["start_date", "emplacement_pk_start", "end_date", "emplacement_pk_end", "duration_sec", "is_member"]) == "era_b"
    assert detect_era(["STARTSTATIONNAME", "STARTSTATIONARRONDISSEMENT", "STARTSTATIONLATITUDE", "STARTSTATIONLONGITUDE", "ENDSTATIONNAME",
                       "ENDSTATIONARRONDISSEMENT", "ENDSTATIONLATITUDE", "ENDSTATIONLONGITUDE", "STARTTIMEMS", "ENDTIMEMS"]) == "era_c"


def test_unknown_schema_stops_the_run():
    with pytest.raises(SchemaDriftError):
        detect_era(["ride_id", "started_at", "ended_at"])


def test_station_name_normalisation():
    assert norm_name("Métro Mont-Royal (Rivard / Mont-Royal)") == norm_name("Metro Mont-Royal (Rivard / Mont-Royal)") == norm_name("METRO MONT-ROYAL (RIVARD / MONT-ROYAL)")


def test_era_c_epoch_ms_is_utc_converted_to_local():
    df = pd.DataFrame({"STARTSTATIONNAME": ["A"], "STARTSTATIONARRONDISSEMENT": ["x"], "STARTSTATIONLATITUDE": [45.5], "STARTSTATIONLONGITUDE": [-73.6],
                       "ENDSTATIONNAME": ["B"], "ENDSTATIONARRONDISSEMENT": ["x"], "ENDSTATIONLATITUDE": [45.5], "ENDSTATIONLONGITUDE": [-73.6],
                       "STARTTIMEMS": [1689368948000], "ENDTIMEMS": [1689369263000]})
    s = to_silver(df, "era_c", "t.csv")
    assert str(s["start_ts"].dt.tz) == config.TZ
    assert s["start_ts"].iloc[0].hour == 17          # 2023-07-14 21:09 UTC = 17:09 EDT
    assert s["duration_sec"].iloc[0] == 315


@pytest.mark.parametrize("era", ["era_a", "era_b", "era_c"])
def test_missing_start_station_is_dropped_and_missing_end_is_kept(era):
    if era == "era_c":
        raw = pd.DataFrame({
            "STARTSTATIONNAME": [None, "  ", "A"],
            "ENDSTATIONNAME": ["B", "B", None],
            "STARTSTATIONLATITUDE": [45.5] * 3, "STARTSTATIONLONGITUDE": [-73.6] * 3,
            "ENDSTATIONLATITUDE": [45.5] * 3, "ENDSTATIONLONGITUDE": [-73.6] * 3,
            "STARTTIMEMS": [1689368948000] * 3, "ENDTIMEMS": [1689369263000] * 3,
        })
    else:
        start, end = ("start_station_code", "end_station_code") if era == "era_a" else ("emplacement_pk_start", "emplacement_pk_end")
        raw = pd.DataFrame({
            "start_date": ["2021-06-01 08:00:00"] * 3,
            "end_date": ["2021-06-01 08:10:00"] * 3,
            start: [None, "  ", "100"], end: ["200", "200", None],
            "duration_sec": [600] * 3, "is_member": [1] * 3,
        })

    silver = to_silver(raw, era, "synthetic.csv")
    cleaned, log = _clean(silver)

    assert log["missing_start_station"] == 2
    assert log["missing_end_station"] == 1
    assert len(cleaned) == 1
    assert pd.isna(cleaned["end_station_key"].iloc[0])
    RideSchema.validate(cleaned)


def test_cleaning_rules_count_what_they_fix():
    ts = pd.Series(pd.date_range("2023-06-01 08:00", periods=6, freq="h", tz=config.TZ))
    df = pd.DataFrame({"ride_id": list("abcdef"), "season": 2023, "month": 6, "start_ts": ts, "end_ts": ts + pd.Timedelta(minutes=10),
                       "duration_sec": [600, 600, 600, 600, 30, 600.0], "start_station_key": "name:a", "end_station_key": ["name:b"] * 5 + ["name:None"],
                       "start_lat": [45.5, -73.6, 45.5, 45.5, 45.5, 45.5], "start_lon": [-73.6, 45.5, -73.6, -73.6, -73.6, -73.6],
                       "end_lat": [45.5, 45.5, 0.0, 45.5, 45.5, 45.5], "end_lon": [-73.6, -73.6, 0.0, -73.6, -73.6, -73.6],
                       "is_member": np.nan, "source_file": "t", "schema_era": "era_c"})
    df.loc[3, "end_ts"] = df.loc[3, "start_ts"] - pd.Timedelta(hours=1)
    out, log = _clean(df)
    assert log["start_latlon_swapped"] == 1 and out.loc[1, "start_lat"] == 45.5
    assert log["end_coords_outside_mtl_nulled"] == 1 and np.isnan(out.loc[2, "end_lat"])
    assert log["end_before_start"] == 1 and log["duration_out_of_range"] == 1
    assert log["missing_end_station"] == 1 and out["end_station_key"].isna().sum() == 1
    RideSchema.validate(out)


@pytest.mark.parametrize("local_staging", [False, True])
def test_process_rides_file_streams_and_preserves_output_on_gate_failure(tmp_path, monkeypatch, local_staging):
    monkeypatch.setattr(config, "ROOT", tmp_path)
    monkeypatch.setattr(config, "SILVER", tmp_path / "silver")
    scratch = tmp_path / "local-scratch"
    monkeypatch.setattr(config, "ETL_TEMP_DIR", scratch if local_staging else None)
    monkeypatch.setattr(silver, "CHUNK", 2)
    monkeypatch.setattr(silver, "register_file", lambda path, kind: {"sha256": "test", "schema_era": "era_c"})
    monkeypatch.setattr(silver, "mark_processed", lambda *args: None)
    monkeypatch.setattr(silver, "log_run", lambda *args, **kwargs: None)

    class Collection:
        def insert_one(self, doc):
            pass

    monkeypatch.setattr(silver, "bronze_db", lambda: {"dq_results": Collection()})
    sqlite_paths = []
    connect = silver.sqlite3.connect

    def track_connect(path, *args, **kwargs):
        sqlite_paths.append(Path(path))
        return connect(path, *args, **kwargs)

    monkeypatch.setattr(silver.sqlite3, "connect", track_connect)
    june = pd.Timestamp("2023-06-01 12:00", tz="UTC").value // 10**6
    july = pd.Timestamp("2023-07-01 12:00", tz="UTC").value // 10**6
    starts = [june, june, june + 600_000, june, july]
    raw = pd.DataFrame({
        "STARTSTATIONNAME": ["A"] * len(starts),
        "ENDSTATIONNAME": ["B"] * len(starts),
        "STARTSTATIONLATITUDE": [45.5] * len(starts), "STARTSTATIONLONGITUDE": [-73.6] * len(starts),
        "ENDSTATIONLATITUDE": [45.5] * len(starts), "ENDSTATIONLONGITUDE": [-73.6] * len(starts),
        "STARTTIMEMS": starts, "ENDTIMEMS": [start + 600_000 for start in starts],
    })
    source = tmp_path / "rides.csv"
    raw.to_csv(source, index=False)

    first = silver.process_rides_file(source)
    assert first["rows_in"] == 5
    assert first["rows_out"] == 3
    assert first["cleaning_log"]["rows_out"] == 3
    assert first["cleaning_log"]["duplicates_in_file"] == 2
    assert len(first["partitions"]) == 2
    paths = [tmp_path / partition for partition in first["partitions"]]
    frames = [pq.ParquetFile(path).read().to_pandas() for path in paths]
    assert sum(map(len, frames)) == 3
    assert pd.concat(frames)["ride_id"].is_unique

    second = silver.process_rides_file(source)
    assert second["rows_out"] == first["rows_out"]
    for path, expected in zip(paths, frames):
        pd.testing.assert_frame_equal(pq.ParquetFile(path).read().to_pandas(), expected)

    previous_bytes = {path: path.read_bytes() for path in paths}
    bad_start = pd.Timestamp("2040-06-01 12:00", tz="UTC").value // 10**6
    raw.loc[2, ["STARTTIMEMS", "ENDTIMEMS"]] = [bad_start, bad_start + 600_000]
    raw.to_csv(source, index=False)
    with pytest.raises(SchemaError):
        silver.process_rides_file(source)
    assert {path: path.read_bytes() for path in paths} == previous_bytes
    assert not list((config.SILVER / "rides").glob(".rides-staging-*"))
    assert len(sqlite_paths) == 3
    assert all(path.parent.parent == (scratch if local_staging else config.SILVER / "rides")
               for path in sqlite_paths)
    if local_staging:
        assert not list(scratch.iterdir())


def test_local_staging_copy_failure_preserves_existing_parquet(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "ETL_TEMP_DIR", tmp_path / "scratch")
    source = tmp_path / "staged.parquet"
    destination = tmp_path / "output.parquet"
    source.write_bytes(b"new")
    destination.write_bytes(b"old")

    def fail_copy(source_file, target_file):
        target_file.write(b"partial")
        raise OSError("copy failed")

    monkeypatch.setattr(silver.shutil, "copyfileobj", fail_copy)
    with pytest.raises(OSError, match="copy failed"):
        silver._publish_parquet(source, destination)
    assert destination.read_bytes() == b"old"
    assert not list(tmp_path.glob(".parquet-*.tmp"))


def _weather_document(year, month, times, temperatures, offset=-18000):
    hourly = {
        "time": times,
        "temperature_2m": temperatures,
        "precipitation": [0.0] * len(times),
        "rain": [0.0] * len(times),
        "snowfall": [0.0] * len(times),
        "wind_speed_10m": [1.0] * len(times),
        "relative_humidity_2m": [50.0] * len(times),
    }
    return {"year": year, "month": month, "payload": {"utc_offset_seconds": offset, "hourly": hourly}}


@pytest.fixture
def weather_store(tmp_path, monkeypatch):
    documents = {}

    class WeatherCollection:
        def find_one(self, query):
            return documents.get((query["year"], query["month"]))

    class ResultsCollection:
        def insert_one(self, doc):
            pass

    monkeypatch.setattr(config, "ROOT", tmp_path)
    monkeypatch.setattr(config, "SILVER", tmp_path / "silver")
    (config.SILVER / "weather").mkdir(parents=True)
    monkeypatch.setattr(silver, "bronze_db", lambda: {
        "weather_raw": WeatherCollection(), "dq_results": ResultsCollection(),
    })
    monkeypatch.setattr(silver, "log_run", lambda *args, **kwargs: None)
    return documents


def test_process_weather_spring_dst_uses_fixed_offset(weather_store, tmp_path):
    weather_store[(2024, 3)] = _weather_document(
        2024, 3, ["2024-03-10T02:00", "2024-03-10T03:00"], [-0.3, -0.6],
    )
    result = silver.process_weather(2024, 3)
    frame = pd.read_parquet(tmp_path / result["partition"]).set_index("ts")

    assert len(frame) == 743
    assert frame.loc[pd.Timestamp("2024-03-10T07:00:00Z"), "temp_c"] == -0.3
    assert frame.loc[pd.Timestamp("2024-03-10T08:00:00Z"), "temp_c"] == -0.6
    assert result["cleaning_log"]["duplicate_hours"] == 0
    assert result["cleaning_log"]["missing_hours_filled_nan"] == 741


def test_process_weather_fall_dst_preserves_both_one_oclock_hours(weather_store, tmp_path):
    weather_store[(2024, 11)] = _weather_document(
        2024, 11, ["2024-11-03T00:00", "2024-11-03T01:00"], [1.0, 2.0],
    )
    result = silver.process_weather(2024, 11)
    frame = pd.read_parquet(tmp_path / result["partition"]).set_index("ts")

    assert len(frame) == 721
    assert frame.loc[pd.Timestamp("2024-11-03T05:00:00Z"), "temp_c"] == 1.0
    assert frame.loc[pd.Timestamp("2024-11-03T06:00:00Z"), "temp_c"] == 2.0
    assert result["cleaning_log"]["duplicate_hours"] == 0


def test_process_weather_uses_adjacent_boundary_and_counts_conflicts_and_gaps(weather_store, tmp_path):
    weather_store[(2024, 5)] = _weather_document(
        2024, 5, ["2024-05-31T23:00", "2024-06-01T00:00"], [4.0, 9.0],
    )
    weather_store[(2024, 6)] = _weather_document(
        2024, 6, ["2024-06-01T00:00", "2024-06-01T01:00"], [5.0, None],
    )
    result = silver.process_weather(2024, 6)
    frame = pd.read_parquet(tmp_path / result["partition"]).set_index("ts")
    log = result["cleaning_log"]

    assert len(frame) == 720
    assert frame.loc[pd.Timestamp("2024-06-01T04:00:00Z"), "temp_c"] == 4.0
    assert frame.loc[pd.Timestamp("2024-06-01T05:00:00Z"), "temp_c"] == 5.0
    assert pd.isna(frame.loc[pd.Timestamp("2024-06-01T06:00:00Z"), "temp_c"])
    assert log["duplicate_hours"] == 1
    assert log["conflicting_overlap_hours"] == 1
    assert log["adjacent_hours_used"] == 1
    assert log["missing_hours_filled_nan"] == 717
    assert log["missing_adjacent_months"] == ["2024-07"]


def test_process_weather_can_use_next_month_with_different_offsets(weather_store, tmp_path):
    weather_store[(2024, 12)] = _weather_document(
        2024, 12, ["2024-12-31T22:00"], [3.0],
    )
    weather_store[(2025, 1)] = _weather_document(
        2025, 1, ["2025-01-01T00:00"], [4.0], offset=-14400,
    )
    result = silver.process_weather(2024, 12)
    frame = pd.read_parquet(tmp_path / result["partition"]).set_index("ts")

    assert len(frame) == 744
    assert frame.loc[pd.Timestamp("2025-01-01T03:00:00Z"), "temp_c"] == 3.0
    assert frame.loc[pd.Timestamp("2025-01-01T04:00:00Z"), "temp_c"] == 4.0
    assert result["cleaning_log"]["adjacent_hours_used"] == 1


def test_process_weather_leap_february_has_696_hours(weather_store):
    weather_store[(2024, 2)] = _weather_document(2024, 2, ["2024-02-01T00:00"], [1.0])
    assert silver.process_weather(2024, 2)["cleaning_log"]["rows_out"] == 696


def test_process_weather_rejects_missing_or_invalid_offset(weather_store):
    doc = _weather_document(2024, 6, ["2024-06-01T00:00"], [1.0], offset=None)
    weather_store[(2024, 6)] = doc
    with pytest.raises(ValueError, match="utc_offset_seconds"):
        silver.process_weather(2024, 6)
    del doc["payload"]["utc_offset_seconds"]
    with pytest.raises(KeyError, match="utc_offset_seconds"):
        silver.process_weather(2024, 6)


@pytest.fixture
def gold_fixture(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "ROOT", tmp_path)
    monkeypatch.setattr(config, "SILVER", tmp_path / "silver")
    monkeypatch.setattr(gold, "GOLD_BATCH", 1)

    def write_rides(month, name, rows):
        directory = config.SILVER / "rides" / "season=2023" / f"month={month:02d}"
        directory.mkdir(parents=True, exist_ok=True)
        pd.DataFrame(rows).to_parquet(directory / name, index=False)

    def ride(ride_id, timestamp, duration, start, end):
        return {
            "ride_id": ride_id, "start_ts": pd.Timestamp(timestamp, tz=config.TZ),
            "duration_sec": duration, "is_member": np.nan,
            "start_station_key": start, "end_station_key": end, "schema_era": "era_c",
        }

    first = ride("a", "2023-06-01 08:00", 60.0, "A", "B")
    write_rides(6, "a.parquet", [first, ride("b", "2023-06-01 09:00", 180.0, "A", None)])
    write_rides(6, "b.parquet", [first])
    write_rides(7, "a.parquet", [ride("c", "2023-07-01 08:00", 120.0, "B", "A")])
    weather_dir = config.SILVER / "weather"
    weather_dir.mkdir(parents=True)
    for month in (6, 7):
        weather = pd.DataFrame({
            "ts": pd.date_range(f"2023-{month:02d}-01", periods=24, freq="h", tz=config.TZ),
            "temp_c": 10.0, "precip_mm": 0.0, "rain_mm": 0.0, "snow_cm": 0.0,
            "wind_kmh": 3.0, "humidity_pct": 50.0,
        })
        weather.to_parquet(weather_dir / f"weather_2023-{month:02d}.parquet", index=False)

    engine = create_engine(f"sqlite:///{tmp_path / 'gold.db'}")

    class EmptyCollection:
        def find(self, query):
            return []

    monkeypatch.setattr(gold, "gold_engine", lambda: engine)
    monkeypatch.setattr(gold, "bronze_db", lambda: {
        "file_manifest": EmptyCollection(), "dq_results": EmptyCollection(),
    })
    monkeypatch.setattr(gold, "log_run", lambda *args, **kwargs: None)
    yield engine
    engine.dispose()


def _gold_snapshot(engine):
    ordering = {
        "daily_rides": "date",
        "hourly_profile": "season, hour",
        "station_day": "date, station_key",
        "weather_daily": "date",
    }
    with engine.connect() as connection:
        return {
            name: pd.read_sql_query(text(f"SELECT * FROM gold_{name} ORDER BY {order}"), connection)
            for name, order in ordering.items()
        }


def test_gold_month_and_season_reload_preserve_exact_results(gold_fixture):
    engine = gold_fixture
    gold.load_gold([2023], month=6)
    initial = _gold_snapshot(engine)
    assert len(initial["daily_rides"]) == 1
    assert initial["hourly_profile"]["rides"].sum() == 3

    gold.load_gold([2023])
    before = _gold_snapshot(engine)

    june = before["daily_rides"].iloc[0]
    assert june["rides"] == 2
    assert june["mean_duration_min"] == 2.0
    assert june["median_duration_min"] == 2.0
    assert before["daily_rides"]["member_share"].isna().all()
    hourly = before["hourly_profile"].set_index("hour")
    assert hourly.loc[8, "rides"] == 2 and hourly.loc[9, "rides"] == 1
    assert hourly.loc[8, "share"] == pytest.approx(2 / 3)
    station = before["station_day"]
    june_a = station[(station["month"] == 6) & (station["station_key"] == "A")].iloc[0]
    assert june_a["departures"] == 2 and june_a["arrivals"] == 0

    gold.load_gold([2023], month=6)
    after_month = _gold_snapshot(engine)
    gold.load_gold([2023])
    after_season = _gold_snapshot(engine)
    for name in before:
        pd.testing.assert_frame_equal(before[name], after_month[name])
        pd.testing.assert_frame_equal(before[name], after_season[name])


def test_gold_uses_local_staging_without_changing_results(gold_fixture, tmp_path, monkeypatch):
    monkeypatch.setattr(config, "ETL_TEMP_DIR", None)
    gold.load_gold([2023], month=6)
    before = _gold_snapshot(gold_fixture)
    scratch = tmp_path / "local-scratch"
    monkeypatch.setattr(config, "ETL_TEMP_DIR", scratch)
    sqlite_paths = []
    connect = gold.sqlite3.connect

    def track_connect(path, *args, **kwargs):
        sqlite_paths.append(Path(path))
        return connect(path, *args, **kwargs)

    monkeypatch.setattr(gold.sqlite3, "connect", track_connect)
    gold.load_gold([2023], month=6)
    after = _gold_snapshot(gold_fixture)
    assert len(sqlite_paths) == 1
    assert sqlite_paths[0].name == "rides.sqlite"
    assert sqlite_paths[0].parent.parent == scratch
    assert not list(scratch.iterdir())
    for name in before:
        pd.testing.assert_frame_equal(before[name], after[name])


def test_gold_failure_rolls_back_all_marts_for_season(gold_fixture, monkeypatch):
    engine = gold_fixture
    gold.load_gold([2023])
    before = _gold_snapshot(engine)
    original = gold._replace

    def fail_on_station(connection, schema, name, frame, keys):
        if schema == "gold" and name == "station_day":
            raise RuntimeError("simulated write failure")
        return original(connection, schema, name, frame, keys)

    monkeypatch.setattr(gold, "_replace", fail_on_station)
    with pytest.raises(RuntimeError, match="simulated write failure"):
        gold.load_gold([2023], month=6)
    after = _gold_snapshot(engine)
    for name in before:
        pd.testing.assert_frame_equal(before[name], after[name])


def test_gold_requires_weather_before_writing(gold_fixture):
    (config.SILVER / "weather" / "weather_2023-06.parquet").unlink()
    with pytest.raises(FileNotFoundError, match="missing Silver weather"):
        gold.load_gold([2023], month=6)
    with gold_fixture.connect() as connection:
        assert not inspect(connection).has_table("gold_daily_rides")


def test_gold_weather_daily_preserves_missing_precipitation():
    weather = pd.DataFrame({
        "ts": pd.date_range("2023-06-01", periods=1, freq="h", tz=config.TZ),
        "temp_c": [np.nan], "precip_mm": [np.nan], "snow_cm": [np.nan], "wind_kmh": [np.nan],
    })
    daily = gold.build_weather_daily(weather)
    assert pd.isna(daily.loc[0, "precip_mm"])
    assert pd.isna(daily.loc[0, "snow_cm"])
    assert pd.isna(daily.loc[0, "rainy_day"])
    assert daily.loc[0, "hours_observed"] == 0


def test_gold_postgres_replace_uses_target_type_for_all_null_columns(monkeypatch):
    class Dialect:
        name = "postgresql"

    class Connection:
        dialect = Dialect()

        def execute(self, statement, params):
            assert params == {"season": 2023}

    class Inspector:
        def has_table(self, table, schema):
            return table == "daily_rides" and schema == "gold"

        def get_columns(self, table, schema):
            return [
                {"name": "member_share", "type": Numeric(6, 4)},
                {"name": "precip_mm", "type": Numeric(8, 2)},
                {"name": "schema_era", "type": Text()},
            ]

    calls = []
    monkeypatch.setattr(gold, "inspect", lambda connection: Inspector())
    monkeypatch.setattr(pd.DataFrame, "to_sql", lambda self, *args, **kwargs: calls.append(kwargs))
    frame = pd.DataFrame({
        "member_share": [None, None],
        "precip_mm": [0.0, None],
        "schema_era": ["era_c", "era_c"],
    })

    assert gold._replace(Connection(), "gold", "daily_rides", frame, {"season": 2023}) == 2
    assert set(calls[0]["dtype"]) == {"member_share"}
    assert isinstance(calls[0]["dtype"]["member_share"], Numeric)
    assert calls[0]["dtype"]["member_share"].scale == 4
    assert frame["member_share"].isna().all()


def test_gold_refresh_ops_preserves_zip_and_csv_manifest_fields(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{tmp_path / 'ops.db'}")

    class Collection:
        def __init__(self, documents):
            self.documents = documents

        def find(self, query):
            return self.documents

    documents = {
        "file_manifest": Collection([
            {"_id": "zip-id", "file_name": "rides.zip", "kind": "zip", "sha256": "a", "season": 2021,
             "url": "https://example.test/rides.zip", "members": ["rides.csv"], "fetched_at": "today"},
            {"_id": "csv-id", "file_name": "rides.csv", "kind": "rides", "sha256": "b", "columns": ["start", "end"]},
        ]),
        "dq_results": Collection([
            {"_id": "dq-1", "stage": "silver", "cleaning_log": {"dropped": 1}},
            {"_id": "dq-2", "stage": "silver", "cleaning_log": {"dropped": 1}},
        ]),
    }
    monkeypatch.setattr(gold, "bronze_db", lambda: documents)
    assert gold._refresh_ops(engine) == {"ops.schema_registry": 2, "ops.dq_results": 2}
    assert gold._refresh_ops(engine) == {"ops.schema_registry": 2, "ops.dq_results": 2}
    with engine.connect() as connection:
        rows = connection.execute(text(
            "SELECT file_name, columns, members, season, source_doc_id, loaded_at "
            "FROM ops_schema_registry ORDER BY file_name"
        )).mappings().all()
        dq = connection.execute(text(
            "SELECT source_doc_id, cleaning_log, loaded_at FROM ops_dq_results ORDER BY source_doc_id"
        )).mappings().all()
    assert json.loads(rows[0]["columns"]) == ["start", "end"]
    assert rows[0]["members"] is None
    assert rows[1]["columns"] is None
    assert json.loads(rows[1]["members"]) == ["rides.csv"]
    assert rows[1]["season"] == 2021
    assert [row["source_doc_id"] for row in rows] == ["csv-id", "zip-id"]
    assert all(row["loaded_at"] is not None for row in rows)
    assert [row["source_doc_id"] for row in dq] == ["dq-1", "dq-2"]
    assert all(json.loads(row["cleaning_log"]) == {"dropped": 1} and row["loaded_at"] for row in dq)

    documents["file_manifest"].documents[0].pop("members")
    gold._refresh_ops(engine)
    with engine.connect() as connection:
        assert connection.execute(text(
            "SELECT members FROM ops_schema_registry WHERE sha256 = 'a'"
        )).scalar_one() is None
    engine.dispose()


def test_gold_refresh_ops_rejects_missing_provenance_before_writing(tmp_path, monkeypatch):
    engine = create_engine(f"sqlite:///{tmp_path / 'ops.db'}")

    class Collection:
        def __init__(self, documents):
            self.documents = documents

        def find(self, query):
            return self.documents

    monkeypatch.setattr(gold, "bronze_db", lambda: {
        "file_manifest": Collection([{"_id": "id", "sha256": "a"}]),
        "dq_results": Collection([{"stage": "silver"}]),
    })
    with pytest.raises(ValueError, match="missing _id"):
        gold._refresh_ops(engine)
    with engine.connect() as connection:
        assert not inspect(connection).has_table("ops_schema_registry")
    engine.dispose()


def test_pipeline_finds_season_files_in_directories_and_legacy_names(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "BRONZE", tmp_path)
    root = tmp_path / "bixi"
    paths = [
        root / "2021" / "2021_donnees_ouvertes.csv",
        root / "2021" / "2021_stations.csv",
        root / "2023" / "nested" / "DonneesOuvertes.csv",
        root / "2023" / "2024_export.csv",
        root / "2024" / "DonneesOuvertes.csv",
        root / "legacy" / "rides_2023.csv",
    ]
    for path in paths:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.touch()

    assert run_pipeline.rides_files(2021) == [paths[0]]
    assert run_pipeline.rides_files(2023) == sorted([paths[2], paths[3], paths[5]])
    assert run_pipeline.rides_files(2024) == [paths[4]]
    assert run_pipeline.rides_files(None) == sorted([p for p in paths if p != paths[1]])
    assert run_pipeline.find_station_file(paths[0]) == paths[1]


def test_pipeline_passes_selected_month_to_gold(tmp_path, monkeypatch):
    source = tmp_path / "rides.csv"
    calls = []
    monkeypatch.setattr(run_pipeline, "log_run", lambda *args, **kwargs: None)
    monkeypatch.setattr(run_pipeline, "rides_files", lambda season: [source])
    monkeypatch.setattr(run_pipeline, "find_station_file", lambda path: None)
    monkeypatch.setattr(run_pipeline, "process_rides_file", lambda path, stations: {
        "schema_era": "era_c", "rows_in": 1, "rows_out": 1, "warnings": [],
    })
    monkeypatch.setattr(run_pipeline, "load_gold", lambda seasons, month=None: calls.append((seasons, month)) or {})
    assert run_pipeline.main(["--season", "2023", "--month", "6", "--skip-weather"]) == 0
    assert calls == [([2023], 6)]


@pytest.mark.parametrize("mongo_config,pg_config,mongo_remote,pg_remote,mongo_live,pg_live", [
    (False, True, True, True, True, True),
    (True, False, True, True, True, True),
    (True, True, False, True, True, True),
    (True, True, True, False, True, True),
    (True, True, True, True, False, True),
    (True, True, True, True, True, False),
])
def test_pipeline_remote_preflight_stops_before_writes(
    monkeypatch, capsys, mongo_config, pg_config, mongo_remote, pg_remote, mongo_live, pg_live
):
    class FakeAdmin:
        def command(self, name):
            if not mongo_live:
                raise run_pipeline.PyMongoError("unavailable")

    class FakeClient:
        admin = FakeAdmin()

    class FakeDatabase:
        client = FakeClient()

    class Dialect:
        name = "postgresql" if pg_remote else "sqlite"

    class Engine:
        dialect = Dialect()

        def connect(self):
            if not pg_live:
                raise run_pipeline.SQLAlchemyError("unavailable")
            return self

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, statement):
            return None

    monkeypatch.setattr(config, "MONGODB_URI", "configured" if mongo_config else "")
    monkeypatch.setattr(config, "DATABASE_URL", "configured" if pg_config else "")
    monkeypatch.setattr(run_pipeline, "Database", FakeDatabase)
    monkeypatch.setattr(run_pipeline, "bronze_db", lambda: FakeDatabase() if mongo_remote else {})
    monkeypatch.setattr(run_pipeline, "gold_engine", lambda: Engine())
    logs = []
    monkeypatch.setattr(run_pipeline, "log_run", lambda *args, **kwargs: logs.append(args))
    assert run_pipeline.main(["--season", "2021", "--require-remote-stores"]) == 1
    assert "PIPELINE STOPPED" in capsys.readouterr().err
    assert not logs


def test_pipeline_remote_preflight_allows_both_remote_stores(monkeypatch):
    class FakeAdmin:
        def command(self, name):
            assert name == "ping"

    class FakeClient:
        admin = FakeAdmin()

    class FakeDatabase:
        client = FakeClient()

    class Dialect:
        name = "postgresql"

    class Engine:
        dialect = Dialect()

        def connect(self):
            return self

        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, statement):
            assert str(statement) == "SELECT 1"

    monkeypatch.setattr(config, "MONGODB_URI", "configured")
    monkeypatch.setattr(config, "DATABASE_URL", "configured")
    monkeypatch.setattr(run_pipeline, "Database", FakeDatabase)
    monkeypatch.setattr(run_pipeline, "bronze_db", lambda: FakeDatabase())
    monkeypatch.setattr(run_pipeline, "gold_engine", lambda: Engine())
    run_pipeline._require_remote_stores()


def test_psi_detects_shift():
    rng = np.random.default_rng(0)
    a = rng.lognormal(6.6, .55, 50000); b = rng.lognormal(6.6, .55, 50000); c = rng.lognormal(6.35, .55, 50000)
    assert psi(a, b) < 0.02 and psi(a, c) > 0.08


def test_psi_includes_outside_values_and_constant_reference():
    ref = np.arange(100)
    observed = psi(ref, ref + 100)
    r = np.full(10, 0.1)
    c = np.clip(np.array([0.] * 9 + [1.]), 1e-6, None)
    assert observed == pytest.approx(np.sum((c - r) * np.log(c / r)))
    assert psi(np.ones(10), np.full(10, 2)) > 1
    with pytest.raises(ValueError, match="non-empty"):
        psi(np.array([]), ref)


def test_categorical_psi_includes_other_categories():
    ref = pd.Series(["a", "a", "b", "b"])
    cur = pd.Series(["a", "c", "c", "c"])
    expected = (.25 - .5) * np.log(.25 / .5) + (.75 - .5) * np.log(.75 / .5)
    assert drift.psi_categorical(ref, cur, top=1) == pytest.approx(expected)


def test_drift_streams_deduplicates_and_replaces_reports(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "SILVER", tmp_path / "silver")
    monkeypatch.setattr(drift, "DRIFT_BATCH", 2)

    def write(season, name, ids, days, hours, era, member, station):
        directory = config.SILVER / "rides" / f"season={season}" / "month=04"
        directory.mkdir(parents=True, exist_ok=True)
        pd.DataFrame({
            "ride_id": ids,
            "start_ts": pd.to_datetime([
                f"{season}-04-{day:02d} {hour:02d}:00" for day, hour in zip(days, hours)
            ]).tz_localize(config.TZ),
            "duration_sec": [600. + i * 60 for i in range(len(ids))],
            "is_member": [member] * len(ids),
            "start_lat": [45.5] * len(ids),
            "start_station_key": [station] * len(ids),
            "schema_era": [era] * len(ids),
        }).to_parquet(directory / name, index=False)

    write(2021, "a.parquet", ["a", "b", "a"], [1, 1, 1], [1, 1, 1], "era_b", 1., "code:1")
    write(2021, "b.parquet", ["c", "b"], [2, 1], [2, 1], "era_b", 1., "code:1")
    write(2023, "a.parquet", ["d", "e", "f"], [1, 2, 2], [0, 0, 2], "era_c", None, "name:a")

    class Collection:
        def __init__(self):
            self.docs = []

        def insert_one(self, doc):
            self.docs.append(doc)

    collections = {"dq_results": Collection(), "drift_reports": Collection()}
    monkeypatch.setattr(drift, "bronze_db", lambda: collections)
    monkeypatch.setattr(drift, "log_run", lambda *args, **kwargs: None)
    data = drift._read_seasons(2021, 2023, sample=2)
    assert (data[2021].total, data[2023].total) == (3, 3)
    assert data[2021].daily == {pd.Timestamp("2021-04-01").date(): 2,
                                pd.Timestamp("2021-04-02").date(): 1}
    assert data[2021].non_null["is_member"] == 3
    assert data[2023].non_null["is_member"] == 0
    assert len(data[2021].sample) == len(data[2023].sample) == 2
    assert collections["dq_results"].docs[-1]["cross_file_duplicates_dropped"] == 2
    repeated = drift._read_seasons(2021, 2023, sample=2)
    pd.testing.assert_frame_equal(data[2021].sample, repeated[2021].sample)
    with pytest.raises(ValueError, match="positive integer"):
        drift._read_seasons(2021, 2023, sample=0)

    engine = create_engine("sqlite://")
    with engine.begin() as connection:
        connection.execute(text("""CREATE TABLE ops_drift_report (
            ref_season INTEGER, cur_season INTEGER, metric TEXT, kind TEXT,
            value REAL, detail TEXT, flag TEXT, computed_at TEXT
        )"""))
    monkeypatch.setattr(drift, "gold_engine", lambda: engine)
    monkeypatch.setattr(drift, "qualify", lambda table: table.replace(".", "_"))
    monkeypatch.setattr(drift.storage, "IS_SQLITE", True)
    report = drift.drift_report(2021, 2023, sample=10)
    assert report.set_index("metric").loc["is_member_availability", "flag"] == "broken"
    assert report.set_index("metric").loc["start_station_mix", "flag"] == "not_comparable"
    assert report.set_index("metric").loc["hour_of_day", "value"] == pytest.approx(0.0)
    drift.drift_report(2021, 2023, sample=10)
    with engine.connect() as connection:
        assert connection.execute(text("SELECT COUNT(*) FROM ops_drift_report")).scalar_one() == len(report)

    def fail_insert(*args, **kwargs):
        raise RuntimeError("insert failed")

    monkeypatch.setattr(pd.DataFrame, "to_sql", fail_insert)
    with pytest.raises(RuntimeError, match="insert failed"):
        drift.drift_report(2021, 2023, sample=10)
    with engine.connect() as connection:
        assert connection.execute(text("SELECT COUNT(*) FROM ops_drift_report")).scalar_one() == len(report)


@pytest.mark.skipif(not GT.exists(), reason="ground truth not distributed")
def test_sample_traps_match_ground_truth():
    gt = json.loads(GT.read_text(encoding="utf-8"))["planted_traps"]
    assert gt["era_a_cross_file_duplicates"] == 500 and gt["era_b_end_before_start"] == 300
