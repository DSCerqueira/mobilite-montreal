-- Mobilité Montréal data platform — gold and ops schemas (Neon PostgreSQL)
-- 420-977-VA · Sprint 2 · Data Engineer
--
-- Bronze lives in object storage + MongoDB (manifests, raw API JSON, run logs).
-- Silver lives in parquet (uniform schema, partitioned by season/month).
-- Gold (below) is what analysts, dashboards and the Sprint 3 feature store read.
-- Loads are idempotent (delete-insert by season/month), so re-running a month is safe.

CREATE SCHEMA IF NOT EXISTS gold;
CREATE SCHEMA IF NOT EXISTS ops;

CREATE TABLE IF NOT EXISTS gold.daily_rides (
    date                DATE PRIMARY KEY,
    season              INTEGER NOT NULL,
    month               INTEGER NOT NULL,
    is_weekend          BOOLEAN,
    rides               INTEGER NOT NULL,
    mean_duration_min   NUMERIC(8,2),
    median_duration_min NUMERIC(8,2),
    member_share        NUMERIC(6,4),          -- NULL from 2022: the source no longer carries the flag
    temp_mean_c         NUMERIC(6,2),
    temp_max_c          NUMERIC(6,2),
    precip_mm           NUMERIC(8,2),
    schema_era          TEXT
);

CREATE TABLE IF NOT EXISTS gold.hourly_profile (
    season  INTEGER NOT NULL,
    hour    INTEGER NOT NULL CHECK (hour BETWEEN 0 AND 23),
    rides   INTEGER NOT NULL,
    share   NUMERIC(8,6),
    PRIMARY KEY (season, hour)
);

CREATE TABLE IF NOT EXISTS gold.station_day (
    date        DATE NOT NULL,
    season      INTEGER NOT NULL,
    month       INTEGER NOT NULL,
    station_key TEXT NOT NULL,                 -- 'code:6184' before 2022, 'name:metro mont-royal (…)' after
    departures  INTEGER NOT NULL DEFAULT 0,
    arrivals    INTEGER NOT NULL DEFAULT 0,
    PRIMARY KEY (date, station_key)
);
CREATE INDEX IF NOT EXISTS ix_station_day_station ON gold.station_day (station_key, date);

CREATE TABLE IF NOT EXISTS gold.weather_daily (
    date            DATE PRIMARY KEY,
    temp_mean_c     NUMERIC(6,2), temp_min_c NUMERIC(6,2), temp_max_c NUMERIC(6,2),
    precip_mm       NUMERIC(8,2), snow_cm NUMERIC(8,2), wind_max_kmh NUMERIC(6,1),
    hours_observed  INTEGER, rainy_day BOOLEAN,
    season          INTEGER, month INTEGER
);

CREATE TABLE IF NOT EXISTS gold.weather_hourly (
    ts TIMESTAMPTZ PRIMARY KEY,
    temperature_2m DOUBLE PRECISION,
    precipitation DOUBLE PRECISION,
    rain DOUBLE PRECISION,
    snowfall DOUBLE PRECISION,
    wind_speed_10m DOUBLE PRECISION,
    relative_humidity_2m DOUBLE PRECISION,
    source_doc_id TEXT NOT NULL,
    loaded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Operational tables: this is what a data engineer is asked about in an incident review
CREATE TABLE IF NOT EXISTS ops.schema_registry (
    file_name TEXT, path TEXT, kind TEXT, sha256 TEXT PRIMARY KEY, size_bytes BIGINT, columns TEXT,
    schema_era TEXT, registered_at TEXT, processed BOOLEAN, rows_in DOUBLE PRECISION, rows_out DOUBLE PRECISION, processed_at TEXT,
    season INTEGER, url TEXT, members TEXT, fetched_at TEXT,
    source_doc_id TEXT NOT NULL, loaded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS ops.dq_results (
    stage TEXT, file TEXT, schema_era TEXT, rows_in DOUBLE PRECISION, rows_out DOUBLE PRECISION,
    cleaning_log TEXT, warnings TEXT, partitions TEXT, year DOUBLE PRECISION, month DOUBLE PRECISION, partition TEXT,
    seasons TEXT, cross_file_duplicates_dropped DOUBLE PRECISION, note TEXT,
    source_doc_id TEXT PRIMARY KEY, loaded_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS ops.drift_report (
    ref_season INTEGER, cur_season INTEGER, metric TEXT, kind TEXT, value DOUBLE PRECISION, detail TEXT, flag TEXT, computed_at TEXT
);

-- Read-only role for analysts / the Sprint 1 dashboard pattern
-- CREATE ROLE analyst_ro LOGIN PASSWORD 'change-me';
-- GRANT USAGE ON SCHEMA gold, ops TO analyst_ro;
-- GRANT SELECT ON ALL TABLES IN SCHEMA gold, ops TO analyst_ro;
-- ALTER DEFAULT PRIVILEGES IN SCHEMA gold GRANT SELECT ON TABLES TO analyst_ro;
