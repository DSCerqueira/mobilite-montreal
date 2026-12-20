# Sprint 2 · Data Engineer — Mobilité Montréal: the BIXI + weather pipeline

**420-977-VA · AI Development Project · LEA.EU Data Science & AI · Vanier College** · Instructor: Steve Ataky, Ph.D.

Studio Mobilité is building the City of Montréal's mobility data platform. First sources: **BIXI open trip data**
(one file per season since 2014, in **three incompatible formats**) and **hourly weather** from the Open-Meteo
archive API. You build the monthly pipeline — bronze (files + MongoDB) → silver (uniform parquet, validated) →
gold (PostgreSQL marts) — idempotent, gated, drift-aware, scheduled on GCP with and without Docker.

Read `docs/Sprint2_Brief_Mobilite_Montreal.pdf` first: problem, requirements per layer, deliverables, rubric.

Pipeline diagram: [sources, stores, orchestration, and monitoring](docs/pipeline_architecture.svg).
See also [limitations and data requests](docs/LIMITATIONS.md) and the
[mobility director briefing](docs/executive_summary.md).

## Package contents

```
sprint2/
├── README.md · requirements.txt · Dockerfile · .dockerignore
├── src/
│   ├── config.py            paths, env, constants (timezone, silver schema)
│   ├── storage.py           MongoDB (Atlas) or JSONL fallback · Neon PostgreSQL or SQLite fallback
│   ├── schema_registry.py   era detection (era_a / era_b / era_c), adapters → uniform schema, SchemaDriftError
│   ├── bronze.py            file manifest (sha256), Open-Meteo fetch, weather_raw, run log
│   ├── silver.py            cleaning rules with counts, pandera gates, parquet partitions, weather tidy-up
│   ├── gold.py              marts (daily_rides, hourly_profile, station_day, weather_daily, ops.*) — delete-insert loads
│   ├── drift.py             schema drift · KPI continuity · PSI/KS distribution drift → ops.drift_report
│   ├── run_pipeline.py      the CLI the scheduler calls (exit 0 ok / 1 stopped)
│   └── download_bixi.py     real data: discovers the season zips on bixi.com and downloads them
├── sql/schema.sql           gold + ops DDL for Neon
├── tests/                   pytest (schema registry, cleaning rules, PSI)
├── notebooks/
│   ├── 00_student_template.ipynb  reference template
│   └── pipeline_walkthrough.ipynb  student working copy; preserve its section structure
└── docs/
    ├── Sprint2_Brief_Mobilite_Montreal.pdf · architecture.svg · pipeline_architecture.svg
    └── deploy_guide.md · LIMITATIONS.md · executive_summary.md
```

## Quick start (students)

Follow the [fresh-clone quick start](README.md#fresh-clone-quick-start) in the
README. No `.env.example` or sample archive is supplied; create a private `.env`
only if you choose to configure your own remote stores.

The professor-provided sample archive was not supplied. The walkthrough uses clearly labeled synthetic fixtures and the local JSONL fallback for incremental demonstrations; these are not the course sample, do not contain the planted defects, and do not demonstrate a complete pipeline run.

Without credentials the pipeline uses `data/bronze/_mongo_fallback/*.jsonl` and
`data/gold.db` (SQLite). With Atlas and Neon it can write to those stores; apply
`sql/schema.sql` before the first PostgreSQL Gold load. The PostgreSQL tables are
not automatically created by the Gold loader.

## Notebook progression: terminal commands (PowerShell)

Run commands from the project root. They are grouped in notebook order; a listed command is
not necessarily a confirmed successful run.

### Section 1: Sources and Bronze

Configure `MONGODB_URI` in `.env` before downloading if the Section 1 evidence must be stored
in MongoDB Atlas. After fixing the year mapping, verify it and review the available seasons
before downloading:

```powershell
# Verify the BIXI URL-to-season mapping before downloading.
python -m pytest tests\test_download_bixi.py -q

# Check which seasons the BIXI page currently offers and verify each URL/year pairing.
python -m src.download_bixi --list

# Download and extract the requested seasons under data\bronze\bixi\<season>.
python -m src.download_bixi --seasons 2021 2023 2024
```

Section 1 then registers the CSVs and loads the weather in the notebook; review weather coverage
as noted below.

#### MongoDB collections used in the pipeline

| Collection | What it stores | Why it is useful |
|---|---|---|
| `file_manifest` | Source-file metadata, including file name, SHA-256 hash, columns, schema era, and processing status. | Identifies files, tracks their history, and helps detect repeated files. It does not contain the ride data itself. |
| `dq_results` | Data-quality results, such as input/output counts, cleaning-rule counts, warnings, and Silver partition paths. | Explains what was cleaned or flagged and where the resulting Parquet files were saved. |
| `pipeline_runs` | Pipeline and processing-step log documents, including step, status, timestamp, and relevant details. | Helps investigate when a step ran and whether it reported success, a warning, or failure. |
| `weather_raw` | Monthly Open-Meteo documents containing the raw API payload and hourly arrays. | Preserves source weather data for inspection or reprocessing. |

Each MongoDB document has an `_id`. BIXI ZIP/CSV files and Silver Parquet files are
stored locally; raw weather is stored both locally as JSON and in MongoDB. Some
`dq_results` and `pipeline_runs` entries are created in later steps. PostgreSQL copies
of `file_manifest` and `dq_results` exist, but their MongoDB `_id` provenance has not
yet been added to those rows.

### Section 2: Schema registry and adapters

The fingerprint, adapter, and unknown-header demonstrations run in notebook cells.

### Section 3: Silver cleaning and quality gates

After fixing the missing-start-station handling, run the focused tests:

```powershell
# Check station handling and cleaning counts.
python -m pytest tests\test_pipeline.py -k "missing_start_station or cleaning_rules" -q

# After adding chunked processing, check those rules and the streaming processor.
python -m pytest tests\test_pipeline.py -k "process_rides_file_streams or missing_start_station or cleaning_rules" -q

# After correcting the weather timestamp conversion, test DST, month boundaries,
# overlap handling, missing hours, and invalid offsets before processing weather.
python -m pytest tests\test_pipeline.py -k process_weather -q
```

Reported results: the first command passed 4 tests; the second passed 5 tests. The weather
tests passed 6 tests (11 deselected), as reported from the activated virtual environment.

#### Implemented Silver processing strategy

The real ride files are too large to assume that an entire season and its transformed
copies will fit comfortably in memory. `process_rides_file()` therefore processes one
source file at a time:

1. Read up to 250,000 CSV rows per chunk and map the detected source era to the common
   Silver schema. The original Bronze file is not modified.
2. Apply the cleaning rules and accumulate their counters for the whole file. Validate
   each cleaned chunk with the Pandera ride schema; a failed check raises an error and
   stops processing.
3. Remove duplicate `ride_id` values within each chunk, then use a temporary on-disk
   SQLite index to detect duplicates across chunks of the same source file. Cross-file
   duplicates are a separate check when Silver rides are read.
4. Write validated rows to temporary Parquet files grouped by season and month. Only after
   every chunk passes validation are those staged files used to replace the corresponding
   output partitions. A validation failure before publishing leaves the previous output
   files in place. Individual final file replacements are not one transaction across all
   partitions.
5. Record the per-file cleaning counts, warnings, and written partitions. Counters describe
   the rules applied in sequence; some actions, such as nulling coordinates or counting
   missing end stations, keep the ride, so not every counter is a row removal.

The temporary SQLite index and staged Parquet files trade additional disk space and I/O for
lower memory use. Space is also needed for existing outputs until replacements are ready.
The notebook validated the saved 2023 and 2024 ride rows in batches after processing.

For weather, the processor interprets each raw ISO timestamp using its response's fixed
UTC offset, converts the instant to Toronto time, and constructs the requested local
calendar month. It uses adjacent raw documents for boundary hours when available, removes
and counts duplicate instants, and logs conflicts. Missing hours remain as rows with
`NaN` measurements. The notebook verified the two April boundary gaps in 2021 and 2023.
No actual weather overlaps were reported; overlap handling was covered by a synthetic
test, not by an observed real-data overlap.

### Section 4: Gold marts and idempotency

The four Neon marts (`daily_rides`, `hourly_profile`, `station_day`, and `weather_daily`)
are populated for the available months of 2021, 2023, and 2024, with SQL queries and
one chart per mart. Month and season reload counts are unchanged for 2021, and
`member_share` is verified NULL for every 2023 and 2024 daily row. The season-by-hour
profile must represent the whole season when a month is reloaded.

The notebook connection check reported `gold store: Neon PostgreSQL`, dialect
`postgresql`, and `SELECT 1` returned `1`. This confirms connectivity, not that the
Gold tables are populated. A subsequent inventory showed all four `gold` tables and
the `ops.dq_results`, `ops.drift_report`, and `ops.schema_registry` tables exist. The
pre-load row count was zero for each of the four Gold marts.
The notebook's Parquet metadata inspection found that the largest monthly ride partition,
July 2024, has 2,050,306 rows and occupies 134.9 MiB on disk (150.1 MiB of uncompressed
Parquet row-group data). This is not a measurement of pandas peak memory use. A subsequent
notebook check reported 31.7 GiB total RAM and 5.4 GiB available at that moment; available
memory can change.

#### Gold processing strategy

The revised loader reads each season's ride Parquet files in batches of 50,000 rows into
a temporary on-disk SQLite database. It deduplicates by `ride_id` across that season,
then calculates the exact daily median, mean and membership share, station-day counts,
and season-wide hourly counts. No new package is required. Month-specific loads replace
the selected month while recomputing the hourly profile from the entire season's Silver
data, so they still scan the whole season.

As in the original Gold implementation, `station_day` assigns both departures and
arrivals to the ride's **start date**. An arrival after midnight is therefore counted on
the preceding day; this limitation has not been changed by the loader rewrite.

The selected monthly marts and seasonal hourly profile are prepared before their database
writes and replaced in a single transaction per season. An absent required Silver weather
file raises an error rather than silently loading incomplete data. If every precipitation
or snowfall reading in a day is missing, its daily total remains NULL rather than becoming
zero. Temporary staging requires extra disk space and I/O; SQLite may also use the system
temporary directory. A multi-season load uses separate transactions, and refreshing the
operational tables happens afterward in its own transaction; a later failure can therefore
leave earlier committed work in place.

The focused tests were run in the user's environment:

```powershell
# Verify Gold aggregates, month/season reloads, rollback, missing weather, and CLI month forwarding.
python -m pytest tests\test_pipeline.py -k "gold or pipeline_passes_selected_month" -q
```

The first run produced **5 passed, 17 deselected** with nine pandas `dt.weekday`
deprecation warnings. After both Gold date accessors were changed to `dt.day_of_week`,
the user reported **5 passed, 17 deselected in 4.27s**, without warnings. After adding
a manifest-refresh regression test, the user reran the suite and reported
**6 passed, 17 deselected in 5.32s**. These local tests do not alone verify a real Neon load.

Before the first real load, check free space on the Silver staging and system temporary
drives and confirm that the selected Gold engine is PostgreSQL. A single-month load
still stages the entire season. The first proposed load was April 2021.
The notebook preflight confirmed PostgreSQL connectivity and reported 311.1 GiB free
on the Silver staging drive and 112.4 GiB free on the system temporary drive. These
are point-in-time measurements, not guaranteed space requirements.

The first April 2021 load reached the operational refresh but failed because
`ops.schema_registry` did not contain `fetched_at`. The Gold transaction precedes that
refresh, so its counts must be checked independently; the load as a whole did not
complete successfully. The manifest also contains ZIP fields `season`, `url`, and
`members`. The schema definition now includes all four, and the loader serializes
`members` as JSON while preserving missing list fields as SQL NULL. A focused regression
test was added. Existing Neon tables required a schema migration; the user applied
the migration and verified the new columns.

The assistant's attempt to run the focused tests using `.venv\Scripts\python.exe`
could not launch its WindowsApps base interpreter. The user reran the focused tests
and reported **6 passed, 17 deselected in 5.32s**. A read-only count confirmed that
the preceding Gold writes committed: April 2021 has 22 `daily_rides` rows, 12,670
`station_day` rows, and 30 `weather_daily` rows; the full 2021 `hourly_profile`
has 24 rows. The initial counts were all zero. On reloading April 2021, counts
remained unchanged: `daily_rides` 22→22, full-season `hourly_profile` 24→24,
`station_day` 12,670→12,670, and `weather_daily` 30→30. The notebook assertion
confirmed all four counts were unchanged. This demonstrates count-level idempotency
for one April 2021 reload, not value-level equivalence or idempotency for other
seasons/months.

The user applied the non-destructive Neon schema migration and verified the four
columns: `fetched_at TEXT`, `members TEXT`, `season INTEGER`, and `url TEXT`.
The subsequent operational refresh reported 7 rows in `ops.schema_registry` and
34 in `ops.dq_results`. The April 2021 reload completed with unchanged mart counts.
The user then queried all four marts once and generated four charts from the current
Gold data: daily rides with mean temperature (22 rows), hourly profile (24 rows),
daily departures/arrivals by station (12,670 rows; busiest station `code:256`), and
daily weather (30 rows). This chart evidence covers April 2021 and the full 2021
hourly profile only. The daily rides chart uses separate y-axes for ride count and
temperature; it visualizes the series and does not establish a causal relationship.
The user then loaded and reloaded all available 2021 months. Counts were unchanged:
`daily_rides` 221→221, `hourly_profile` 24→24, `station_day` 146,197→146,197,
and `weather_daily` 244→244. This is count-level evidence for a full-season reload,
not a row-by-row comparison. Both loads reported 7 schema registry and 34 DQ rows.

The user also queried and charted the full available 2021 daily rides with weather:
221 rows, from 2021-04-09 through 2021-11-15. A full-season station departures
chart identified `code:256` as the busiest 2021 station by total departures. The
weather-only chart covers April. The Silver inventory for 2021 covers April through
November, not all twelve calendar months.
The hourly profile chart compares 2021, 2023, and 2024. Each season has 24 hourly
rows; sums of stored shares were 1.000001, 1.000000, and 0.999999, respectively
(rounding at six decimal places).
The user charted a weekday profile from the daily rides mart for April–November.
Friday has the highest share in each season: 15.41% (2021), 15.83% (2023), and
15.57% (2024). The query returned 221, 233, and 244 observed daily rows respectively.
This common month filter does not ensure identical date coverage or equal numbers of
observed weekdays; missing dates were not treated as zero.

The first 2023 load failed while inserting `gold.daily_rides`: PostgreSQL rejected an
all-NULL `member_share` column bound as VARCHAR instead of NUMERIC. The error occurred
inside the per-season Gold transaction, before the operational refresh. The loader now
uses the existing PostgreSQL column type for each all-NULL DataFrame column; this
preserves NULL rather than replacing it with zero and also covers other nullable
columns. The user reran the focused tests and reported **7 passed, 17 deselected in
17.83s**, and a read-only query found zero rows in each 2023 mart after the failure.
Python syntax and Git whitespace checks passed in the assistant's environment. The
user then tested the updated replacement function against a temporary PostgreSQL
table: one row was inserted with a NULL numeric member share, and the query reported
zero non-NULL member shares. The 2023 retry succeeded: `daily_rides` 264 rows,
`hourly_profile` 24, `station_day` 177,256, and `weather_daily` 275. A SQL query
confirmed that all 264 2023 `member_share` values were NULL.
The subsequent 2024 load succeeded: `daily_rides` 366 rows, `hourly_profile` 24,
`station_day` 219,790, and `weather_daily` 366. A SQL query confirmed that all 366
2024 `member_share` values were NULL. Both loads reported 7 schema registry and 34
DQ rows.

### MongoDB documents to PostgreSQL rows

The original Gold operational refresh populated Neon `ops.schema_registry` and
`ops.dq_results` (7 and 34 rows), but replaced the tables and dropped MongoDB `_id`.
The loader has since been changed to keyed upserts and the existing rows migrated to
preserve provenance. The assignment also requires source document IDs and load
timestamps on hourly weather rows, plus a repeat-load duplicate check.

The assignment's illustrative transformer localizes naive timestamps as Toronto
wall time and drops ambiguous hours. The observed real Open-Meteo documents use
their response's fixed `utc_offset_seconds`, so that illustrative localization must
not be applied blindly: convert using each real document's offset as in the Silver
weather fix. Z-suffixed timestamps already represent UTC and must not be reinterpreted
as naive local times. Validate parallel array lengths and surface missing or invalid
source fields before writing. The proposed first step is a read-only inventory of
one actual document from each of the three MongoDB collections. The notebook inventory
found MongoDB ObjectIds in all three sample documents. The May 2024 weather document
reported an offset of -18,000 seconds and 744 hours; all seven required parallel arrays
were lists of length 744. This verifies alignment for that document only.
The notebook then transformed that document into 744 in-memory hourly rows. Its first
source label corresponds to 2024-05-01 05:00 UTC, or 01:00 Toronto daylight time, and
the rows include their MongoDB source document ID. This was a preview, not a PostgreSQL
load.
The user created `gold.weather_hourly` in Neon and verified its column types, non-null
provenance columns, and `ts` primary key. The matching table definition was added to
`sql/schema.sql`. The May 2024 preview was upserted twice: total rows and distinct
timestamps were 0 before the first load, 744 afterward, and 744 after the second load.
All 744 rows pointed to the source document and none lacked provenance. This verifies
count-level idempotency for that document, not a row-by-row comparison or a load of
all weather documents; the second upsert updates `loaded_at`.
The subsequent read-only inventory of all MongoDB weather documents found 29 documents,
21,240 hourly rows, and 21,240 distinct timestamps. All required arrays were aligned;
no within-document duplicates, overlaps, or conflicting timestamps were reported.
Every observed document used `utc_offset_seconds = -18000`. The full hourly load has
since been run twice. The notebook reported unchanged counts, unique timestamps,
no missing provenance, and 21,240 source rows checked with zero incorrect source IDs.
A subsequent row-by-row comparison with the transformed MongoDB weather data found
no missing or extra timestamps and zero mismatches in source IDs or any of the six
weather measurements. The repeat-load check demonstrates count-level idempotency;
the comparison verifies the final loaded values.
The source-key inventory found 7 MongoDB manifest documents with no missing or
duplicate SHA-256 keys, and 34 DQ documents; all 41 documents had an `_id`. Neon
contained 7 manifest rows with no missing or duplicate SHA-256 keys and 34 DQ rows.
Matching counts alone do not prove which DQ row came from which MongoDB document.
A subsequent read-only reconciliation found no manifest key differences and no
DQ content differences between MongoDB and Neon. It also found one group of repeated
identical MongoDB DQ reports, so their original IDs cannot be inferred from the
indistinguishable existing Neon rows. A provenance migration must address this
ambiguity explicitly rather than claiming an arbitrary historical match.
The user selected rebuilding the DQ projection from the MongoDB documents. The Gold
operational refresh and new-table DDL have been updated to use SHA-256 upserts for
manifests and MongoDB document ID upserts for DQ reports, retaining `source_doc_id` and
`loaded_at`. New focused tests cover repeated loads, distinct IDs for identical DQ
documents, missing provenance, and optional fields. Python syntax and Git whitespace
checks passed, and the user reported **8 passed, 17 deselected in 15.46s**. The
upsert was then extracted into a connection-scoped helper so the migration can reuse
the same logic inside its transaction; the user reran the focused tests and reported
**8 passed, 17 deselected in 4.32s**. The user then ran the PostgreSQL migration:
it committed with `ops.schema_registry` 7→7 and `ops.dq_results` 34→34, after
checking the source and destination content and each new source document ID within
the transaction. The operational refresh was subsequently run twice; both tables'
counts remained unchanged at 7 and 34, their respective keys were distinct, and no
rows were missing provenance. This demonstrates count-level idempotency, not
row-by-row equivalence. Legacy SQLite operational tables still require a provenance
migration before the updated refresh.

### Section 5: Drift report

The notebook requires two season comparisons: one across the 2022 format break
(2021 vs 2023) and one within the newer format (2023 vs 2024), plus a distribution
chart with PSI and an interpretation. The original `drift_report()` loaded and
deduplicated all Silver rides for both seasons in memory before sampling. The
notebook's Parquet metadata inventory found 5,481,219 rows in 8 files for 2021,
11,523,690 in 9 files for 2023, and 13,028,484 in 12 files for 2024; those totals
can include cross-file duplicates.

The drift code has been revised to read bounded batches, deduplicate ride IDs using
a temporary on-disk SQLite database, and take reproducible samples for distribution
metrics. KPI availability and daily volumes use the full deduplicated data. PSI now
includes values outside the reference range and groups other station categories
together; incompatible station-key formats are marked not comparable. PostgreSQL
report replacement is transactional. The user ran the focused tests:
**4 passed, 24 deselected in 19.91s**. That run reported pandas weekday deprecation
warnings; the code has since been updated to use `day_of_week`. Hour and weekday PSI
also now use reference quantile bins, with duplicate edges collapsed; categorical
station mix uses the reference top 50 categories plus an other category instead.
After those changes, the user reran the focused tests: **4 passed, 24 deselected in
4.41s**, with no warnings reported. A notebook preflight reported 107.6 GiB free in
the temporary directory, reachable PostgreSQL and MongoDB, and no existing PostgreSQL
drift reports. Actual temporary disk use and run time have not yet been measured.

The first full report, 2021 → 2023, completed with nine metrics. It reported a schema
change from `era_b` to `era_c` and a broken membership KPI as non-null availability
fell from 100% to 0%. Sampled duration PSI was 0.000877, hour-of-day PSI 0.003628,
and weekday PSI 0.000591 (all stable). The duration KS p-value was 3.7e-13 despite
the low PSI. Station mix was marked not comparable because the station key formats
differ. Mean rides per observed day increased from 24,802 to 43,650, approximately
76%; the seasons have different month coverage, which limits direct comparison.
The 2023 → 2024 report showed the same `era_c` schema and membership availability
at 0% in both seasons. Duration PSI was 0.000322, hour-of-day PSI 0.001721, and
weekday PSI 0.000829 (stable); station-mix PSI was 0.106738 (moderate).
Mean rides per observed day declined from 43,650 to 35,597, approximately 18.4%;
the seasons have different month coverage. The guide's expected moderate duration
and hour shifts were not observed in these real data and must not be reported as
having occurred. An unchanged 0% membership-availability flag does not mean that
the membership KPI is available. A subsequent PostgreSQL query confirmed nine
distinct metric rows for each season pair, with no duplicate pair/metric keys.
The notebook chart of the 2023 and 2024 Gold hourly profiles showed a 17:00 peak
in both seasons. Hour-of-day PSI was 0.001738 using the full Gold counts versus
0.001721 in the sampled drift report; both are stable. These values use different
populations and should not be presented as the same calculation.
The duration distribution chart recreated the report samples and matched its
PSI of 0.000322. It compared 198,895 non-null durations from 2023 with 198,906
from 2024. Recreating the samples and producing that chart took 34.2 minutes;
this is not a measured runtime for either complete drift report.

### Section 6: orchestration and deployment

The full pipeline command is `python -m src.run_pipeline --season 2023`. The original
`--season` filter checked CSV filenames for the year, but the observed 2023 and 2024
filenames do not include it. Discovery has been updated to recognize the top-level
season directory, with filename matching retained for legacy layouts; a focused test
was added. The user reported **2 passed, 27 deselected in 15.13s** for the focused
discovery and month-forwarding tests. These tests used isolated files and mocked
processing; a real CLI run was verified later, as described below.
The notebook then confirmed one ride file for each requested season and the 2021
station file. Their sizes were 336.1 MiB (2021), 1,866.8 MiB (2023), and 2,471 MiB
(2024).

A monthly CLI run processes each selected season's entire rides CSV into Silver, even
when Gold is limited to one month. It also processes the selected month's weather,
replaces that month's Gold partitions and the season's hourly profile, and refreshes
operational rows. It can therefore take substantial time and changes persistent data.
The new optional `--require-remote-stores` flag stops before pipeline processing if
MongoDB or PostgreSQL is unavailable; workflows without the flag keep the existing
local fallback behavior. The user reported **9 passed, 27 deselected in 21.81s**
for the remote-store preflight, season discovery, and month-forwarding tests. These
tests use mocks and do not replace a real connection or full-pipeline check.
The April 2021 preflight subsequently reached the remote stores, validated 7
manifest and 34 DQ documents for the operational projection, and reported
311.0 GiB free on the Silver drive. Before the CLI run, PostgreSQL contained
22 April daily-rides rows, 12,670 April station-day rows, 30 April weather-daily
rows, and 24 hourly-profile rows for the full 2021 season.
The user then ran `python -m src.run_pipeline --season 2021 --month 4
--require-remote-stores`. The output identified MongoDB Atlas and Neon PostgreSQL,
reported 5,566,351 input and 5,481,219 output rides with no warnings, and finished
in 974.8 seconds. Gold reported 22 daily-rides, 12,670 station-day, 30
weather-daily, and 24 hourly-profile rows; the operational refresh reported 7
manifest and 36 DQ documents. The process exit code and post-run database counts
were then checked: the exit code was **0**, and all four PostgreSQL Gold counts
matched the baseline. PostgreSQL held 7 manifest and 36 DQ rows, with distinct
keys and no missing provenance. This is evidence for one successful local run;
a second run is still needed for the planned repeat-run check.

For the VM demonstration, the user confirmed that cron was active and that the VM
uses UTC. The existing `first-full-run-2024-06.log` showed Silver completion but no
Gold result or exit code; no pipeline process was found when checked. A temporary
cron entry was subsequently scheduled for 2026-12-19 23:50 UTC to run June 2024,
writing output and the exit code to `data/logs/cron-2024-06.log`. The user reported
that the log showed a 23:50:01 UTC start, 13,275,326 input and 13,028,484 Silver
rides, no warnings, and pipeline completion in 8,478.8 seconds with exit code 0.
Gold reported 30 daily-rides, 25,021 station-day, 30 weather-daily, and 24
season-wide hourly-profile rows. The other existing VM log showed no pipeline output.
The user subsequently reported that a PostgreSQL query matched all four baseline
counts, with zero changes. This is count-level, not row-by-row, evidence. The first
temporary cron entry was removed; it was a demonstration, not a recurring schedule.
The user then scheduled a repeat VM run for 2026-12-20 02:55 UTC. Its log reported
the same input and Silver row counts and Gold results, no warnings, 8,515.1 seconds
of pipeline time, and exit code 0. The user reported that the post-repeat PostgreSQL
counts again matched the first VM run, with zero changes across all four tables.
This confirms count-level repeatability, not row-by-row equality. The user plans to
leave the temporary repeat entry in place until the VM is deleted; its next matching
date is December 20, 2027, and it is not a recurring monthly schedule. An isolated
VM cron test with a fake header subsequently stopped at the schema gate with exit code
1; it used local JSONL fallback storage, not the remote-store flag. Its log is
`data/logs/cron-fake-header-20261220T063830Z.log`.

A separate recurring VM cron schedule was configured for 06:15 Montréal time on the
first of each month. Two UTC cron entries account for daylight saving time. The
notebook verified the entries and reported the next scheduled run as January 1, 2027,
11:15 UTC (06:15 EST), targeting December 2026. This is configuration evidence:
the monthly run has not yet been observed. Its log will be
`data/logs/cron-monthly.log`.

**Previous-month limitations:** the schedule passes the previous calendar year and
month to the existing pipeline, but it does not download BIXI files. The relevant
season file must already be on the VM. The pipeline does not reliably check whether
that annual file contains rides for the requested month, so a missing month may not
produce an error or warning. If the season file is absent, the run returns exit code
1, but weather data may already have been fetched and updated. The pipeline reads
the entire annual rides file and writes its available Silver partitions, even though
weather and monthly Gold are restricted to the selected month. A missed or late
month is not automatically retried or backfilled: the next monthly run selects a new
previous month. The VM must be running when cron fires; preserve its logs before
deleting it.

#### Cloud Run job configuration

The deployed `mobilite-etl` job was inspected on 2026-12-19 in project
`vanier-mobilite`, region `northamerica-northeast1`. Its configuration is recorded in
[`mobilite-etl.yaml`](mobilite-etl.yaml):

- Arguments: `--season 2024 --month 6 --require-remote-stores`. The full 2024 rides
  CSV is processed into Silver; Gold refreshes June and the full-season hourly profile.
- Resources: 2 vCPUs and 8 GiB memory; timeout: 30 minutes per attempt; retries: 1.
- Storage: GCS bucket `mobilite` is mounted at `/app/data`. MongoDB and PostgreSQL
  connection strings are provided through Secret Manager.
- The image was rebuilt and the deployed image reference was copied into the YAML.
  Applying the YAML does not rebuild the image; after a future rebuild, update the YAML
  image reference before applying it again.

The GCS mount was initially read-only, causing a write-permission error; writable
access was later tested successfully. A separate earlier execution reached the
30-minute timeout, and its retry logged GCS FUSE out-of-order writes involving
Silver's SQLite database. Writable access did not make GCS FUSE suitable for SQLite
journaling. The Docker image sets `ETL_TEMP_DIR=/tmp/etl`, so Silver and Gold
temporary files, including SQLite databases and journals, are staged locally rather
than on the GCS mount. Completed Silver Parquet files are copied to the mounted
destination. Cloud Run's writable filesystem uses task memory and is ephemeral, so
temporary data disappears after execution and 8 GiB may not be sufficient for a
season's temporary files.

The user reported **6 passed, 33 deselected in 21.17s** for focused staging and
regression tests. Cloud Run execution `mobilite-etl-6wbdt` subsequently completed
successfully with the rebuilt image and June 2024 arguments on 2026-12-19. Its logs
reported 13,275,326 input rides, 13,028,484 Silver rides, no warnings, and 1,528.2
seconds of pipeline time. Gold reported 30 daily-rides rows, 25,021 station-day rows,
30 weather-daily rows, and 24 season-wide hourly-profile rows. This was a manually
executed Cloud Run run; separate scheduled-execution evidence is recorded below.
The notebook's subsequent baseline query returned 30 June daily-rides rows, 25,021
June station-day rows, 30 June weather-daily rows, and 24 season-wide hourly-profile
rows. These counts match the Cloud Run log; they do not prove row-by-row equality.
An attempted local June 2024 run later exited 1 when Windows denied replacement of
the December 2024 Silver Parquet file. The run did not reach the Gold load; earlier
Silver partitions and weather may already have been updated. This was an I/O failure,
not the required fake-header quality-gate demonstration. The notebook's prior
validation code retains a `ParquetFile` variable, which may hold the file open; the
specific cause of the denial has not yet been confirmed.
The user subsequently reported a successful local June 2024 run with exit code 0:
13,275,326 input rides, 13,028,484 Silver rides, no warnings, and 5,935.8 seconds
of pipeline time. Its Gold output reported 30 daily-rides, 25,021 station-day,
30 weather-daily, and 24 season-wide hourly-profile rows. The user then queried
PostgreSQL and confirmed that all four counts matched the prior baseline, with zero
count changes. This does not establish row-by-row equality.
The user also ran an isolated local fake-header test using temporary files and the
JSONL fallback. The real orchestrator rejected the unknown header and returned
exit code 1; this does not establish a deployed failure or test the remote-store flag.

#### Cloud Run scheduled run and gated-failure evidence

A temporary Cloud Scheduler job, `mobilite-etl-demo-2024-06`, was configured with
the UTC schedule `47 8 20 12 *`. It triggered Cloud Run execution
`mobilite-etl-hd786` at 2026-12-20 08:47 UTC. The execution completed successfully at
09:13:25 UTC with no task retries. Logs confirmed the `mobilite` GCS FUSE mount,
MongoDB Atlas and Neon PostgreSQL stores, 13,275,326 input rides, 13,028,484 Silver
rows, no warnings, and `Container called exit(0)`. The Scheduler job was paused after
the test. This proves one Scheduler-triggered execution, not a permanent monthly
schedule; the temporary schedule would recur annually if resumed.

Before and after the scheduled execution, the Gold counts matched: 30
`daily_rides`, 25,021 `station_day`, 30 `weather_daily`, and 24 season-wide
`hourly_profile` rows. The comparison is count-level and does not prove row-by-row
equality.

For the deployed gated-failure demonstration, a separate job,
`mobilite-etl-schema-gate-demo`, reused the production image but had no GCS mount or
database secret references. Execution `mobilite-etl-schema-gate-demo-9qb82` used a
fake CSV with the header `unknown_column`; the pipeline reported that it matched no
registered schema and the task/container exited with code 1. Logs identified Bronze
storage as local JSONL fallback. This isolates the schema-gate test from production
data and remote stores.

#### Path A and Path B comparison

| Evidence | Path A — VM + cron | Path B — Cloud Run Job + Scheduler |
|---|---|---|
| Successful run | Two June 2024 cron runs completed with exit code 0; each processed 13,275,326 input rides into 13,028,484 Silver rows with no warnings. | Scheduler-triggered June 2024 execution `mobilite-etl-hd786` completed with exit code 0; 13,275,326 input rides became 13,028,484 Silver rows with no warnings. |
| Gold counts | Both runs had 30 `daily_rides`, 25,021 `station_day`, 30 `weather_daily`, and 24 season-wide `hourly_profile` rows; repeated-run counts were unchanged. | Before and after the scheduled run: 30 `daily_rides`, 25,021 `station_day`, 30 `weather_daily`, and 24 season-wide `hourly_profile` rows; counts were unchanged. |
| Gated failure | Fake-header cron test stopped at the schema gate with exit code 1; used local JSONL fallback. Log: `data/logs/cron-fake-header-20261220T063830Z.log`. | Isolated fake-header Cloud Run execution `mobilite-etl-schema-gate-demo-9qb82` stopped at the schema gate with task/container exit code 1; no GCS mount or database secrets. |
| Schedule status | Recurring first-of-month schedule at 06:15 Montréal time is configured to target the previous month; its first recurring execution has not yet been observed. | Temporary Scheduler test triggered one successful execution, then was paused. No permanent monthly Cloud Scheduler job is active. |

Both deployment paths therefore have a successful June 2024 pipeline run and an
isolated gated-failure demonstration. Gold count matches are count-level evidence,
not row-by-row equality. The recurring VM schedule is configuration evidence only;
the Cloud Run Scheduler evidence is a one-time paused demonstration.

To run the deployed job, use:

```powershell
gcloud run jobs execute mobilite-etl --region=northamerica-northeast1 --project=vanier-mobilite --wait
```

This executes the job against the configured remote stores and can incur cloud charges.
The `GCS_BUCKET` environment variable does not itself upload Bronze files; the mounted
bucket must already contain the required input files.

## Code changes and fixes

- `src/download_bixi.py`: derive the season from the ZIP filename rather than the CDN upload
  directory; reject explicit URLs without a unique filename year. Regression tests are in
  `tests/test_download_bixi.py`.
- `src/schema_registry.py`: preserve missing or blank station names and codes as null keys
  instead of converting them to misleading strings.
- `src/silver.py`: drop and count rides with missing start-station keys as
  `missing_start_station`; keep missing end-station keys nullable. Focused tests are in
  `tests/test_pipeline.py`.
- `src/silver.py`: process ride files chunk by chunk, use a temporary on-disk SQLite index
  for cross-chunk duplicate detection, and stage monthly Parquet output before replacing
  existing files. This reduces memory use but requires additional disk space.
- `src/silver.py`: interpret each Open-Meteo ISO timestamp using its response's fixed
  `utc_offset_seconds`, then convert the resulting instant to `America/Toronto`. Weather
  output uses the requested local calendar month and, when available, adjacent raw months
  for boundary hours. The requested month's data takes precedence on overlap; overlaps,
  conflicting overlap rows, adjacent hours used, missing neighbors, and missing timestamps
  are logged. Missing timestamps produce null measurements; a present row with a null
  temperature is not counted as a missing hour. Focused tests are in `tests/test_pipeline.py`.
- `src/gold.py`: add disk-backed batched aggregation, month-specific replacement,
  season-wide hourly recomputation, and transactional replacement. Preserve missing
  daily precipitation and snowfall as NULL. Focused tests are in `tests/test_pipeline.py`;
  the April 2021 CLI run verified a real Neon load.
- `src/run_pipeline.py`: forward the selected month to the Gold loader. The separate
  season-file discovery issue was corrected as described above.

The focused Silver tests passed as reported above. The notebook has processed the three ride
files with the updated cleaning rule; the reported 2021 rerun includes the new missing-start
counter.

## Open-Meteo browser check

On 2026-12-15, the following request was opened in the browser for Montréal
(`45.5088`, `-73.5878`), with local timezone `America/Toronto`, for June 1–2, 2024:

[Open the Open-Meteo JSON response](https://archive-api.open-meteo.com/v1/archive?latitude=45.5088&longitude=-73.5878&start_date=2024-06-01&end_date=2024-06-02&hourly=temperature_2m%2Cprecipitation%2Crain%2Csnowfall%2Cwind_speed_10m%2Crelative_humidity_2m&timezone=America%2FToronto)

The response contains location and timezone metadata, an `hourly_units` object, and an
`hourly` object with parallel arrays: `time`, `temperature_2m`, `precipitation`, `rain`,
`snowfall`, `wind_speed_10m`, and `relative_humidity_2m`. Values at the same index describe
the same hour. For example, index 0 was `2024-06-01T00:00`, with temperature `12.2 °C`
and relative humidity `74%`. The returned coordinates (`45.51845`, `-73.61069`) differ
from the requested coordinates. This two-day check does not replace the notebook's monthly
weather ingestion or MongoDB evidence.

## Data availability and walkthrough status

- The instructor-only sample generator, planted-defect ground truth, and solution notebook are not included in this workspace.
- `pipeline_walkthrough.ipynb` is the student working copy of the template. Keep its sections and add explanations and code incrementally.
- The Section 1 checks reported that re-registering one file and reloading one weather month added no duplicates. A separate before/after comparison confirmed that the selected file's manifest document was unchanged by re-registration; weather document contents were not compared.
- In Section 2, one synthetic ride for each schema era passed the adapter checks, including repeatability, Silver columns, Toronto timezones, and missing membership in `era_c`. These examples are not real BIXI records.
- A fake CSV header caused `detect_era()` to raise `SchemaDriftError` with the unrecognized columns. This demonstrated the detector, not a complete pipeline run.
- In Section 3, a synthetic ride with `is_member = 2.0` failed the Pandera `isin([0.0, 1.0])` check. This demonstrated the quality gate directly, not a full pipeline failure.
- A 2023 sample failed validation because a ride had no start-station key. The cleaning rule now drops and counts rides with a missing or blank start station; the original Bronze data is unchanged. After the fix, 10,000-row samples for 2023 and 2024 passed the gate, with one and two missing start stations dropped, respectively.
- The Section 3 input inventory showed ride CSVs of approximately 352 MB (2021), 1,958 MB (2023), and 2,591 MB (2024). Chunked processing requires temporary disk space.
- A 10,000-row sample from the real 2021 file passed the Silver gate after cleaning: 207 rows were removed for out-of-range durations, 22 end-coordinate pairs were nulled, and 9,793 rows remained. These are sample counts, not full-file results.
- The original full 2021 ride-file run reported 5,566,351 input rows, including 616 unparseable start times and 84,516 out-of-range durations; 5,481,219 rows remained. A subsequent run with the updated rule reported zero missing start stations.
- The chunked 2023 run reported 11,790,840 input rows and 11,523,690 output rows, including 263,265 out-of-range durations, 3,835 missing start stations, and 50 duplicate rides removed. It reported no warnings; the notebook subsequently validated all 11,523,690 saved rows in batches.
- The chunked 2024 run reported 13,275,326 input rows and 13,028,484 output rows, including 245,610 out-of-range durations, 1,222 missing start stations, and 10 duplicate rides removed. It reported no warnings; the notebook subsequently validated all 13,028,484 saved rows in batches.
- The weather coverage check found five ride-start months missing both local JSON and MongoDB documents: December 2023 and January–March and December 2024. The subsequent load reported one MongoDB document for each; February 2024 contained 696 raw hourly entries and each of the other four contained 744.
- The stored weather responses report a fixed UTC offset of -05:00. On March 10, 2024,
  the raw labels 02:00 and 03:00 represent 03:00 and 04:00 Toronto daylight time,
  respectively, not duplicate instants. The notebook check confirmed these mappings for
  the real March document, with temperatures -0.3 and -0.6 °C. Six focused synthetic
  weather tests passed. The reported March Silver output retained both readings at 03:00
  and 04:00, with no duplicate or conflicting hours and no missing adjacent documents.
  Toronto months crossing DST have 743 hours in March and 721 in November; February 2024
  has 696 hours.
- The eight 2021 Silver weather partitions passed the notebook's complete hourly-index
  checks. April reported one missing hour because the adjacent March document was not
  loaded; November reported the absent December document but no missing hours. November
  contained 721 rows. No duplicate or conflicting hours were reported in these months.
- The nine 2023 Silver weather partitions passed the notebook's complete hourly-index
  checks. April reported one missing hour because the adjacent March document was not
  loaded. November contained 721 rows. No duplicate or conflicting hours were reported
  in these months.
- The twelve 2024 Silver weather partitions passed the notebook's complete hourly-index
  checks, including 696 rows in February, 743 in March, and 721 in November. No missing,
  duplicate, or conflicting hours were reported. December's adjacent January 2025
  document was absent, but no December hour was missing.
- The notebook inspected April 1 at midnight in the 2021 and 2023 Silver weather files:
  both boundary rows were present and all six weather measurements were `NaN`, consistent
  with the missing adjacent March documents.
- No real weather overlaps were reported. The passing focused tests cover a synthetic
  overlap; the optional synthetic overlap demonstration in the notebook was skipped.
- The notebook listed 29 ride and 29 weather Parquet files; every listed path existed.
- Synthetic fixtures support limited demonstrations only; the instructor's planted-defect
  ground truth was not supplied. Real-data pipeline runs are recorded in Section 6.

## Data licences

BIXI Montréal open data — CC BY 4.0 (Ville de Montréal open-data portal). Open-Meteo — CC BY 4.0. Neither contains personal data.
