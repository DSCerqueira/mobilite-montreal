# Mobilité Montréal: project history and technical decision log

## Evidence and scope

This is a reconstruction of a student data-engineering project, not a claim that
every proposed feature was completed. It uses the available Copilot conversation
and checkpoints, the saved [walkthrough notebook](notebooks/pipeline_walkthrough.ipynb),
[implementation notes](readme_draft.md), [limitations](docs/LIMITATIONS.md),
[executive summary](docs/executive_summary.md), and current source and deployment
configuration. The [course brief](docs/Sprint2_Brief_Mobilite_Montreal.pdf) and
[roadmap](docs/Sprint2_Roadmap_interactive.html) framed the assignment.

The available conversation history is incomplete; exact dates, commands, cloud
resource creation steps, and the reasons for some early choices cannot always be
recovered. Earlier work in a separate workspace variant is not necessarily the
current implementation. Where records conflict, this document prioritizes current
code and the latest saved execution evidence. Historical cloud states are not a
live inventory.

**Status vocabulary:** Implemented means present in the current repository;
tested means supported by a recorded test or execution; proposed means discussed
but not confirmed in the current implementation; superseded means replaced or
withdrawn; not verified means evidence is insufficient. Test and data counts
below are historical observations, not promises about a new run.

## 1. Project overview

The academic objective was to build and explain a reproducible Montréal mobility
pipeline, combining BIXI open trip data with Open-Meteo weather. The intended
audience includes a mobility director who needs interpretable aggregate measures,
and classmates or instructors who need to inspect and reproduce the work.

The assignment called for at least three real seasons spanning the 2022 source
format break, schema handling, data-quality evidence, analytical marts, drift
analysis, two deployment paths, architecture decisions, limitations, and an
executed walkthrough. The selected main seasons were 2021, 2023, and 2024. The
professor's sample archive and planted-defect ground truth were not provided;
synthetic checks and real-data cleaning counts cannot establish the missing
ground-truth result.

The implemented design uses Python for ingestion and transformation; local files
or Google Cloud Storage (GCS) for Bronze source files and Silver Parquet;
MongoDB Atlas for manifests, raw weather and operational records; and Neon
PostgreSQL for Gold marts. A local JavaScript Object Notation Lines (JSONL) and
SQLite fallback supports offline-style development. A Compute Engine virtual
machine (VM) with cron and a containerized Cloud Run Job were both demonstrated.
The [architecture diagram](docs/pipeline_architecture.svg) and [README](README.md)
provide shorter views.

## 2. Initial planning and architecture decisions

The work began from an existing pipeline skeleton rather than a blank project.
The student requested an approved, incremental roadmap, an evidence notebook
covering all eight template sections, and instructions to write and run cells
personally instead of having the assistant edit or execute the notebook. The
initial plan was revised when the stated sample was confirmed unavailable.

| Technology or choice | Role and reason | Alternative or constraint |
|---|---|---|
| Python, pandas, Pandera and PyArrow | Source adapters, tabular cleaning, validation and Parquet processing; Python also runs the orchestrator and tests. | The work is a single-process project, not a deployed distributed compute system. |
| BIXI and Open-Meteo | Public ride records and hourly Montréal weather support descriptive mobility analysis. | Differing seasonal headers, coverage and weather time interpretation require explicit handling. |
| Bronze / Silver / Gold | Preserve source evidence, normalize and validate rows, then serve curated aggregates. | One undifferentiated store would blur provenance and cleaning decisions. |
| MongoDB Atlas | Flexible manifests, weather payloads, quality and run records; a JSONL stand-in is available locally. | Storing millions of ride facts as documents was rejected in favor of columnar files. |
| Parquet | Partitioned analytical Silver ride and weather files. | CSV alone lacks the same columnar storage and scanning characteristics. |
| Neon PostgreSQL | Relational Gold marts and operational projections for SQL queries. | Local SQLite is a fallback, not evidence that Neon was used. |
| SQLite | Local fallback database and separate temporary disk-backed processing state. | Keeping all deduplication and aggregation state in memory was unsuitable for the observed file sizes. |
| GCS, Docker and Cloud Run | Persistent mounted data, reproducible image, and a run-to-completion cloud job. | The container filesystem is ephemeral; a bucket name alone is not a file upload or mount. |
| Compute Engine and cron | A second execution path with VM-local files and scheduled commands. | The VM must remain available and maintained; Cloud Run has different operational and storage constraints. |

These are supported roles and rationales, not a claim that every tool was chosen
after a formal benchmark. An earlier separate workspace explored a GCS entrypoint
and different month filtering; the current repository instead uses the mounted
data directory and the month behavior described below. An automatic scheduling
module discussed later was withdrawn at the student's request; it is not part of
the current implementation.

## 3. Development environment and infrastructure setup

### Local environment and repository

The repository organizes Python modules in [`src`](src), SQL definitions in
[`sql`](sql), tests in [`tests`](tests), the student-owned notebook in
[`notebooks`](notebooks), and supporting documents in [`docs`](docs). Generated
data and private credentials should not be committed. The
[README](README.md) documents a fresh clone and Python 3.12 virtual environment:

```powershell
git clone https://github.com/DSCerqueira/mobilite-montreal.git
cd mobilite-montreal
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m pytest -q
```

These are setup instructions, not commands run for this summary. An independent
classmate fresh-clone trial remains **not verified**. A user-reported local suite
result is recorded in section 10.

### Configuration and stores

| Setting or resource | Recorded configuration and meaning |
|---|---|
| `MONGODB_URI` | Private Atlas connection value; empty or unavailable can select the local JSONL fallback unless strict remote preflight is requested. |
| `DATABASE_URL` | Private SQLAlchemy-compatible PostgreSQL connection value; empty or unavailable can select local SQLite unless strict preflight is requested. |
| `MONGO_DB` | MongoDB database name; defaults to `mobilite_bronze`. |
| `GCS_BUCKET` | Optional bucket name; setting it does **not** upload or mount files. |
| `ETL_TEMP_DIR` | Optional local staging directory used by processing. The final image sets `/tmp/etl`. |
| PostgreSQL schema | [`sql/schema.sql`](sql/schema.sql) must be applied to a new remote test database before Gold loading; remote tables are not automatically created by the loader. |
| Secrets | Cloud Run references Secret Manager secrets `mobilite-mongo` and `mobilite-pg`; secret values are deliberately omitted here. |
| Cloud project and bucket | The recorded project is `vanier-mobilite`; bucket `mobilite` is mounted into the Cloud Run job. The exact original bucket creation procedure is not established by the available evidence. |
| IAM | The recorded runtime service account had project-level `roles/editor`; this is broader than least privilege. Exact initial role-grant commands and present-day permissions are not independently verified. |

Environment values already set in the shell take precedence over a local `.env`.
The strict `--require-remote-stores` option checks both databases before pipeline
processing; ordinary runs can report and use fallbacks. A previous conversation
flagged credential-like example configuration and recommended rotation. The
rotation and current secret hygiene were not independently verified during this
documentation task; no values are reproduced here.

### Container and cloud configuration

The [Dockerfile](Dockerfile) starts from `python:3.12-slim`, installs
[`requirements.txt`](requirements.txt), copies source and SQL, sets
`ETL_TEMP_DIR=/tmp/etl`, and invokes `python -m src.run_pipeline`. It does not
copy the local data directory. Although a Dockerfile comment mentions runtime
downloads, the entrypoint does not call the BIXI downloader automatically.

The recorded [Cloud Run configuration](mobilite-etl.yaml) uses an Artifact
Registry image, 2 CPUs, 8 GiB memory, a 1,800-second timeout per attempt, one
retry, and a writable GCS FUSE mount of `mobilite` at `/app/data`. The tested
arguments were `--season 2024 --month 6 --require-remote-stores`; secret values
are injected at runtime. The image was rebuilt and the job subsequently
succeeded, but the complete original build/push transcript and every
configuration change cannot be reconstructed.

## 4. Data engineering pipeline implementation

The logical order below follows the roadmap and saved evidence, not exact dates
for every edit. See [`src`](src) and the [walkthrough](notebooks/pipeline_walkthrough.ipynb)
for implementation and recorded examples.

1. **Acquire and inspect sources.** [`download_bixi.py`](src/download_bixi.py)
   discovers and extracts seasonal BIXI archives under `data/bronze/bixi`;
   `--list` only lists available seasons. A fixed URL-year parsing issue is
   discussed in section 6. [`bronze.py`](src/bronze.py) obtains monthly
   Open-Meteo responses for Montréal. The payload retains the weather data and
   adds request metadata; hourly variables are parallel arrays.
2. **Register Bronze.** BIXI file manifests record filename, header, size,
   SHA-256 digest and schema era in MongoDB, keyed by file content. Weather is
   retained as a local JSON file and a MongoDB `weather_raw` document keyed by
   year and month. MongoDB also records pipeline runs and data-quality results.
   JSONL is the local substitute when remote storage is not required.
3. **Detect and adapt schemas.** [`schema_registry.py`](src/schema_registry.py)
   recognizes `era_a` (2014–2020), `era_b` (2021), and `era_c` (2022 onward).
   Early eras use station codes and optional station files. The later format
   carries station names and coordinates, but no membership flag; it derives
   duration from timestamps. Unknown headers raise a schema error instead of
   being silently skipped.
4. **Clean and validate Silver.** [`silver.py`](src/silver.py) processes rides
   in 250,000-row chunks, records cleaning counts, handles invalid or missing
   values and coordinates according to the rules, applies Pandera checks, and
   stages partitioned Parquet. Derived ride IDs use timestamps and station keys.
   Missing start-station keys are dropped and counted; a missing end-station key
   can remain nullable.
   A temporary SQLite `seen.sqlite` tracks duplicates across chunks. Staged
   monthly files are published individually; publication across all partitions
   is not one atomic transaction. A hard gate stops the run, but earlier writes
   may already have occurred.
5. **Normalize weather.** Open-Meteo labels are interpreted using each
   response's fixed `utc_offset_seconds`, converted to UTC, and then to
   `America/Toronto`. Adjacent monthly responses can supply boundary hours.
   Missing boundary measurements remain null rather than becoming zero. Silver
   weather is also partitioned Parquet.
6. **Build Gold.** [`gold.py`](src/gold.py) reads Parquet in 50,000-row batches
   and uses temporary SQLite for scalable aggregation, deduplication and exact
   daily medians. `daily_rides`, `station_day`, `weather_daily`, and a
   season-wide `hourly_profile` are loaded into PostgreSQL or the local fallback.
   For each season, affected mart rows are deleted and replaced in a transaction;
   operational metadata refresh is separate. A monthly run still processes the
   annual ride file and stages the full season for the hourly profile. Missing
   required weather partitions cause an error; an entirely missing daily
   precipitation or snowfall total remains null, not zero.
7. **Project and check provenance.** The pipeline refreshes manifest and quality
   projections into operational PostgreSQL tables, preserving `source_doc_id`
   and `loaded_at`. The notebook separately transforms MongoDB weather documents
   into `gold.weather_hourly` with timestamp-keyed upserts. That hourly
   transformation is **not automated in `src`**.
8. **Assess drift and orchestrate.** [`drift.py`](src/drift.py) uses 50,000-row
   batches, temporary SQLite, and reproducible samples of up to 200,000 rows per
   season for distribution comparison. Availability and daily volume use full
   data. Population Stability Index (PSI) bands and supporting
   Kolmogorov–Smirnov (KS) statistics flag differences for review.
   [`run_pipeline.py`](src/run_pipeline.py) orchestrates the stages, reports
   failures with nonzero exit status, and records run status in MongoDB or its
   local fallback.

### Recorded real-data evidence

| Season | Rides input | Silver rides output | Existing ride Parquet files |
|---|---:|---:|---:|
| 2021 | 5,566,351 | 5,481,219 | 8 |
| 2023 | 11,790,840 | 11,523,690 | 9 |
| 2024 | 13,275,326 | 13,028,484 | 12 |

The notebook recorded 29 weather documents producing 21,240 unique hourly rows,
with zero missing or extra rows and no source-ID or measurement mismatches in a
separate comparison. It also recorded 7 manifest and 34 quality projection
rows, with no missing operational provenance. A one-time DQ projection rebuild
was needed to restore reliable IDs. These results are for the observed state, not
a guarantee for future data.

Recorded drift for 2021 to 2023 crossed `era_b` to `era_c`: membership
availability changed from 100% to 0%; duration PSI was 0.000877 and station mix
was not comparable. For 2023 to 2024, duration PSI was 0.000322 and station-mix
PSI was 0.106738, classified moderate. PSI below 0.10 is labeled stable,
0.10–below 0.25 moderate, and 0.25 or more major. These are heuristics, not
causal conclusions; the seasons have different coverage.

## 5. Important technical decisions and rationale

| Decision | Context | Alternatives | Rationale and final implementation | Status |
|---|---|---|---|---|
| Separate Bronze, Silver and Gold | Source evidence and analytical needs differ. | Transform directly into one database. | Keep source files and metadata, validated Parquet, and relational marts in distinct layers. | Implemented and tested. |
| Store Silver rides in Parquet | Millions of ride rows need analytical scans. | A MongoDB document for every ride. | Partitioned columnar files hold ride facts; MongoDB holds metadata, weather and operations. | Implemented and tested. |
| Use derived ride IDs and disk-backed deduplication | No native ride ID; files exceed comfortable in-memory processing. | Trust duplicates or retain all seen keys in memory. | Deterministic field-derived ID plus temporary SQLite across chunks; collisions between otherwise distinct rides remain possible. | Implemented; identity limitation unresolved. |
| Stage SQLite locally in Cloud Run | SQLite journal writes failed on the GCS FUSE mount. | Run SQLite on FUSE; keep everything in memory; download/copy source files at startup. | Use `/tmp/etl` for processing state and publish completed Parquet to the mount. `/tmp` is ephemeral and consumes task memory. | Implemented and tested; capacity remains a risk. |
| Replace Gold partitions transactionally | Repeated loads must remove stale aggregates. | Upsert only. | Delete and insert selected mart partitions in a season transaction; metadata uses separate keyed upserts. | Implemented; count-level reload tested. |
| Fail on unknown headers or hard gates | Silent skipping could yield incomplete reports. | Skip the file and continue. | Raise an error and return nonzero; isolated failure tests exercised both deployment paths. | Implemented and tested; not a whole-pipeline rollback. |
| Use normalized names for newer station keys | Later source lacks previous station codes. | Invent codes or assert cross-era identity. | Use normalized names without claiming a verified crosswalk. | Implemented; name collisions and renames unresolved. |
| PSI bands with supporting KS | Distribution changes need interpretable review. | One binary significance test. | Report heuristic severity bands and compare like-for-like coverage before interpretation. | Implemented and tested; thresholds are not proof of cause. |
| Strict remote preflight for deployment | Fallback could make an unavailable cloud database look like a successful remote load. | Permit fallback during every run. | Deployments use `--require-remote-stores`; local fallback remains useful for development and isolated failures. | Implemented and tested. |
| Fixed job and external schedulers | The pipeline requires season/month arguments. | Add an automatic scheduler module inside the repository. | VM cron computes a previous month; the Cloud Scheduler demonstration used fixed arguments. The extra scheduler module was withdrawn. | VM schedule configured, first recurring run unobserved; Cloud demonstration paused. |

## 6. Troubleshooting and problems solved

Each entry distinguishes the observed symptom from any unproven cause.

### Incorrect BIXI season folder

- **Problem:** Some archives appeared under the wrong season; `--list` also
  did not download files.
- **Root cause:** The explicit-URL path had searched the whole URL and could
  select the CDN upload year rather than the dataset year. The exact command
  that produced the misplaced files was not established.
- **Investigation:** Compared years in archive filenames and URL directories,
  inspected downloader logic, and checked existing local headers.
- **Solutions considered:** Infer from the URL or use the archive filename.
- **Final solution:** Extract the season from the filename and report a missing
  year; use `--seasons` to download, not `--list`.
- **Outcome:** The code path was corrected; already misplaced files required
  separate inspection and were not automatically moved.

### Notebook import and local environment

- **Problem:** A notebook subprocess returned `ModuleNotFoundError: No module
  named 'src'`; earlier test attempts also encountered a sandbox restriction.
- **Root cause:** The subprocess was started from `notebooks`, not the project
  root. The test restriction was access to an installed package path, not a
  demonstrated pipeline defect.
- **Investigation:** Printed the notebook working directory, project root and
  available season files; the user later ran the test suite.
- **Solutions considered:** Change the process working directory or rely on
  notebook-local imports.
- **Final solution:** Launch module commands from the project root and use the
  intended virtual environment; the user adjusted access and ran tests.
- **Outcome:** The working-directory issue was understood. The subsequent
  user-reported suite result was 42 passed and 1 skipped.

### Missing sample and schema/quality evidence

- **Problem:** The assignment referred to planted defects, but no sample or
  ground truth was supplied; BIXI headers also changed across eras.
- **Root cause:** The sample was unavailable; later real files use a different
  schema and lack membership and earlier station identifiers.
- **Investigation:** Compared real headers, registry fingerprints and synthetic
  adapter/gate examples. A synthetic invalid membership value raised a Pandera
  `SchemaError`; a fake header was also tested through the orchestrator.
- **Solutions considered:** Assume real anomalies were the planted defects,
  skip unknown formats, or demonstrate known synthetic cases separately.
- **Final solution:** Use explicit adapters and fail on unknown schemas; label
  synthetic results as synthetic and real cleaning counts as observations.
- **Outcome:** Gates and real-data processing were demonstrated; the required
  planted-defect ground-truth check remains unverified.

### Missing start-station keys

- **Problem:** A real 2023 sample failed validation because a ride had no
  start-station key.
- **Root cause:** Missing or blank source station values were not consistently
  handled before the required start-key validation.
- **Investigation:** Inspected source and adapted values; ran focused cleaning
  checks and 10,000-row samples for 2023 and 2024.
- **Solutions considered:** Keep incomplete starts, reject the complete file,
  or drop and count affected rides while retaining nullable end stations.
- **Final solution:** Preserve missing values as null keys; drop and count
  missing starts, while retaining missing ends under the documented rule.
- **Outcome:** The samples passed, and the later full-season results include
  the missing-start counts. Original Bronze files were not changed.

### Weather time zones and missing boundary hours

- **Problem:** Daylight-saving transitions and month boundaries produced
  confusing apparent overlaps or gaps.
- **Root cause:** Treating fixed-offset response labels as if they were already
  Toronto wall times gives incorrect results. Adjacent months were not always
  available to supply boundary observations.
- **Investigation:** Compared response offsets, converted timestamps and
  inspected March and April boundary rows.
- **Solutions considered:** Localize labels directly to Toronto or convert via
  the response offset and UTC.
- **Final solution:** Use fixed-offset to UTC to Toronto conversion and merge
  available adjacent-month data without inventing missing measurements.
- **Outcome:** March 2024 raw `02:00` and `03:00` map to 03:00 and 04:00
  Toronto daylight time, respectively; April 2021 and April 2023 each retain
  one all-null boundary hour when preceding March data is missing. A separate
  coverage check found five ride-start months without weather documents; those
  months were subsequently loaded, not silently treated as dry weather.

### Large files, Gold types and provenance

- **Problem:** Multi-million-row processing required bounded resources; a Gold
  load failed on an all-null membership column, and older DQ projections had
  ambiguous source IDs.
- **Root cause:** Large in-memory operations were impractical; PostgreSQL type
  inference treated all-null `member_share` as a string; identical historical
  DQ records made the previous ID mapping ambiguous.
- **Investigation:** Examined chunked processing, database errors, source IDs
  and row-by-row weather reconciliation.
- **Solutions considered:** In-memory sets/aggregates, inferred SQL types, or
  keyed disk-backed state and explicit target types.
- **Final solution:** Chunk rides and Parquet, use temporary SQLite for
  deduplication and aggregation, reflect target SQL types, and rebuild the DQ
  projection once from its source.
- **Outcome:** Recorded real-season and provenance checks succeeded; the hourly
  weather projection still requires the notebook.

### Remote database configuration and fallback

- **Problem:** A remote destination could be unavailable while a normal run
  continued with local storage.
- **Root cause:** Local JSONL and SQLite fallbacks are intentional in the
  storage helpers. No single network or credential root cause is established
  for every earlier connectivity question.
- **Investigation:** Checked the selected store messages and added remote
  connectivity checks before deployment processing.
- **Solutions considered:** Disable fallbacks completely or keep them for
  local work and require a remote preflight in cloud runs.
- **Final solution:** Use `--require-remote-stores` for the demonstrated remote
  job; use private environment variables or Secret Manager references.
- **Outcome:** Successful Cloud Run logs identified both remote stores. This
  does not prove that future credentials, network rules or permissions work.

### GCS permissions, SQLite journals and Cloud Run image

- **Problem:** The initial GCS FUSE mount was read-only. After writable access
  was tested, SQLite journal writes produced
  `BufferedWriteHandler.OutOfOrderError` on the mount.
- **Root cause:** The first failure was a read-only mount/permission
  configuration. The second was a separate FUSE write-order behavior unsuitable
  for SQLite's local filesystem-style journal operations.
- **Investigation:** Checked job mount configuration, attempted a write, read
  execution logs, and compared the image reference before and after updates.
- **Solutions considered:** Fix mount write access, keep SQLite on FUSE, use
  ephemeral local storage, or download/copy Bronze into the container.
- **Final solution:** Make the data mount writable, place SQLite databases,
  journals and staging under `/tmp/etl`, then publish completed files. Rebuild
  the image and update the job's image reference.
- **Outcome:** A later Cloud Run execution succeeded. Applying YAML or executing
  an existing job alone does not rebuild its image. `/tmp` disappears after the
  task and consumes memory; 8 GiB is not a guarantee of adequate headroom.
  Concurrent writers and SQLite file locking were not demonstrated safe; avoid
  overlapping runs against shared outputs until concurrency is designed and
  tested.

### Windows file replacement and scheduled execution

- **Problem:** Windows once denied replacement of a staged Silver Parquet file;
  later demonstrations also needed proof that scheduled requests actually ran.
- **Root cause:** The replacement error did not identify the holder. A remaining
  Parquet reader was plausible, not confirmed. Scheduler request acceptance is
  not the same as a successful container execution.
- **Investigation:** Reviewed file access and run logs; compared task exit status
  and Gold counts before and after scheduled runs.
- **Solutions considered:** Close readers or viewers, inspect permissions, and
  verify the execution rather than assuming delivery means success.
- **Final solution:** A later local June run succeeded; VM and Cloud Run logs
  and isolated failure demonstrations were retained as evidence.
- **Outcome:** The particular Windows failure was not conclusively diagnosed.
  Both cloud paths demonstrated success and fake-header failure, but count
  equality alone does not prove identical rows.

## 7. Cloud deployment and execution

### Path A: Compute Engine and cron

The recorded VM `mobilite-etl` in `us-central1-c` used local project files and
Python dependencies. Two June 2024 cron demonstrations returned exit 0; a
separate isolated fake-header test returned exit 1. The VM's configured monthly
cron uses two UTC entries guarded by Toronto's current offset to target 06:15
Montréal time on the first day of the month, processing the previous calendar
month. At the last observation its next run was January 1, 2027, targeting
December 2026; the first recurring run was **not observed**. A demonstration
entry may recur annually if left installed. The VM must be running, and its
logs should be preserved before deletion.

### Path B: Cloud Run Job and Scheduler

| Item | Last recorded configuration or evidence |
|---|---|
| Job and region | `mobilite-etl`, `northamerica-northeast1` |
| Source/image | Dockerfile-based Python 3.12 image in Artifact Registry; configured job references an image digest. |
| Data | Bucket `mobilite` mounted at `/app/data`; existing Bronze files must be present. |
| Temporary processing | `/tmp/etl` for SQLite and staging; ephemeral and charged against container memory. |
| Runtime | 2 CPUs, 8 GiB, 30 minutes per attempt, one retry; fixed June 2024 arguments with remote preflight. |
| Secrets and identity | Secret Manager references inject database settings; recorded service account had broad project-level Editor access. |
| Direct job execution | `mobilite-etl-6wbdt` succeeded on 2026-12-19. |
| Scheduler demonstration | On 2026-12-20 at 08:47 UTC, Scheduler triggered `mobilite-etl-hd786`; it completed at 09:13:25 UTC with exit 0 and no retries. Scheduler was then paused. |
| Isolated gate | `mobilite-etl-schema-gate-demo-9qb82` exited 1 for an unknown header; it used no production GCS mount or database secrets and used local fallback. |

The conversation proposed the following source build/deploy command, run from
the project root. It builds/deploys and can change cloud resources; it is shown
as historical procedure, **not run by this documentation task**:

```powershell
gcloud run jobs deploy mobilite-etl --source . --region=northamerica-northeast1 --project=vanier-mobilite
```

Building from source creates an image and publishes it to the configured registry.
The exact full build/push transcript is not available. After a rebuild, inspect
the resulting job image, arguments, mount, identity and secret references; do not
assume an old YAML digest points to the new image. Execution and inspection
commands discussed for the job include:

```powershell
gcloud run jobs execute mobilite-etl --region=northamerica-northeast1 --project=vanier-mobilite
gcloud run jobs describe mobilite-etl --region=northamerica-northeast1 --project=vanier-mobilite
gcloud run jobs executions list --job=mobilite-etl --region=northamerica-northeast1 --project=vanier-mobilite
```

Execution starts work and can update data; description and listing inspect
configuration/status. Review Cloud Run execution and container logs for the
specific execution, including exit code and retries, rather than treating a
Scheduler delivery as success. The saved notebook contains the demonstrated log
inspection and before/after SQL checks.

### Compared results

| Evidence | VM + cron | Cloud Run + Scheduler |
|---|---|---|
| Successful June 2024 processing | Two scheduled demonstrations exited 0. | Scheduler-triggered execution exited 0; no retries. |
| Gold counts | 30 daily rides, 25,021 station-day, 30 weather-daily, 24 season-wide hourly rows on repeated runs. | Same before/after counts: 30, 25,021, 30, 24 respectively. |
| Failure demonstration | Isolated fake-header cron run exited 1. | Separate fake-header job exited 1 without production mounts or database secrets. |
| Recurring schedule | Configured, first recurring run not observed. | Demonstration paused; no permanent monthly schedule established. |

Matching counts support repeatability only at the count level. The automated
paths do not download missing BIXI files, reliably detect an absent month in an
annual file, or perform automatic backfills.

## 8. Final architecture and data flow

```mermaid
flowchart LR
    BIXI[BIXI seasonal archives and CSVs] --> DOWNLOAD[Manual downloader]
    DOWNLOAD --> BRONZE[Bronze files: local disk or GCS mount]
    METEO[Open-Meteo API] --> WEATHER[Bronze weather JSON]
    WEATHER --> MONGO[MongoDB Atlas: weather, manifests, DQ and run logs]
    BRONZE --> REGISTRY[Schema detection and adapters]
    REGISTRY --> MONGO
    REGISTRY --> RIDES[Silver rides: partitioned Parquet]
    MONGO --> WTRANS[Weather transformation]
    WTRANS --> WPARQUET[Silver weather: partitioned Parquet]
    RIDES --> GOLD[Gold aggregation with temporary SQLite]
    WPARQUET --> GOLD
    GOLD --> PG[Neon PostgreSQL: Gold marts]
    MONGO --> OPS[Operational metadata projection]
    OPS --> PG
    MONGO -. notebook-only hourly weather upsert .-> PG
    RIDES --> DRIFT[On-demand drift analysis]
    DRIFT --> MONGO
    DRIFT --> PG
    PG --> CONSUMERS[SQL, notebook charts and reports]
    CRON[VM cron] -. triggers .-> RUN[Pipeline orchestrator]
    SCHED[Cloud Scheduler demo: paused] -. triggers .-> RUNJOB[Cloud Run Job]
    RUNJOB -. invokes .-> RUN
    RUN -. coordinates .-> REGISTRY
    RUN -. coordinates .-> WTRANS
    RUN -. coordinates .-> GOLD
    TMP[Local staging: VM disk or Cloud Run /tmp/etl] -. SQLite and staged files .-> GOLD
    TMP -. duplicate tracking and staging .-> RIDES
```

Locally or on the VM, files reside on the host filesystem. On Cloud Run, the
bucket mount supplies persistent data, while temporary SQLite state and journals
use container-local storage. The diagram shows the tested remote-store path;
local JSONL/SQLite fallbacks apply when remote stores are not required.
Monitoring consists of available run/DQ records, execution logs and on-demand
drift reports; an automated alert policy has not been demonstrated.

## 9. Limitations, trade-offs and known issues

The primary interpretation guide is [LIMITATIONS.md](docs/LIMITATIONS.md).

| Area | Limitation or follow-up |
|---|---|
| Business interpretation | Counts describe retained completed trips, not suppressed demand, capacity needs, individual routes, rider demographics, equity, or the causal effect of weather or policy. |
| Identity and continuity | Derived ride IDs can merge distinct trips; normalized station names may change or collide. Membership is unavailable in the newer era; null is not zero. |
| Dates and coverage | Seasons differ in available dates. `station_day` assigns arrivals to the ride start date; missing weather remains missing, not zero. |
| Requested data | Ask BIXI/the City for a non-personal native ride ID, persistent station IDs and historical crosswalk, bike type/e-bike flag, dock capacity, availability, rebalancing, and documented corrections/coverage. |
| Performance | Month runs still process annual rides and stage the full season for the hourly profile. Disk, runtime and Cloud Run memory should be measured on each larger season. |
| Reliability | Per-partition Silver publication and separate operational projections are not one end-to-end transaction. Retry, overlapping runs, recovery, late files and backfills need further design and testing. |
| Observability | No verified alert policy for failed or missed runs, freshness, retry, memory or storage; PSI/KS flags need human review and comparable coverage. |
| Security | Replace the observed broad Editor grant with tested least-privilege roles; manage and rotate secrets privately. Current live permissions and rotation status were not checked. |
| Automation | `gold.weather_hourly` is notebook-only; VM first recurring run is unobserved, and the Cloud Scheduler demonstration is paused. |
| Reproducibility | Instructor ground truth and an independent fresh-clone trial remain unavailable or unverified. |

## 10. Final implementation status

| Component | Status | Evidence and qualification |
|---|---|---|
| Bronze, schema adapters, Silver, Gold | Implemented and exercised | Real 2021, 2023 and 2024 data and Neon marts are recorded in the notebook. |
| Validation and drift | Tested | Synthetic checks, real cleaning counts, two cross-season reports, and isolated schema-stop demonstrations; planted-defect ground truth unavailable. |
| Local tests | User-reported | `42 passed, 1 skipped in 24.98s`, exit 0, with remote stores disabled; the skip requires undistributed instructor ground truth. Not rerun for this summary. |
| MongoDB-to-PostgreSQL provenance | Tested | Notebook reconciliation recorded no weather source-ID or measurement mismatches; hourly weather loading remains notebook-only. |
| VM deployment | Tested | Two June 2024 success runs and one isolated failure; first configured recurring monthly run not observed. |
| Cloud Run deployment | Tested | A direct run and a Scheduler-triggered run succeeded; isolated fake-header job failed as intended. Scheduler demo paused. |
| Fresh-clone reproducibility | Not verified | A classmate has not yet independently cloned and followed the README. |
| Production readiness | Incomplete | Least privilege, alerts, source freshness/backfills, concurrency, recovery, and a verified continuing schedule remain open. |

## 11. Lessons learned

1. A mounted object store is not automatically equivalent to a local filesystem:
   SQLite journals need suitable write semantics, and ephemeral `/tmp` has
   memory and lifetime limits.
2. Source filenames, schema signatures and timezone offsets are data contracts;
   inspect them instead of inferring meaning from directory names or clock labels.
3. Disk-backed state and chunking make a small single-process pipeline practical,
   but introduce staging, performance, capacity and concurrency considerations.
4. Idempotency needs a defined key and replacement scope. Stable row counts are
   useful evidence, not a proof of equal contents or source-native identity.
5. Fail-closed validation and strict remote-store preflight prevent silent
   partial interpretations, but do not by themselves roll back earlier writes.
6. Image rebuild, job configuration, Scheduler delivery and successful
   execution are distinct events. Inspect the actual image, execution and logs.
7. Missing measurements and source fields must remain distinguishable from
   zero; aggregate correlations and drift flags do not explain causes.
8. A reproducible project needs clear setup, private secrets, least privilege,
   independent verification and operational alerting as well as code.

## 12. Project timeline and milestones

Dates below are included only where recorded; other phases use logical sequence.
Some development and experimentation overlapped.

| Phase / date | Main activity and decision | Problem and resulting status |
|---|---|---|
| Initial exploration, date not established | Reviewed an existing skeleton, course brief and roadmap; planned eight notebook sections and a step-by-step workflow. | Sample expectations and existing implementation needed verification. |
| Environment and source discovery | Set up Python, repository conventions, secret handling and BIXI/Open-Meteo inspection. | Wrong URL-year inference was corrected; missing sample confirmed by the student. |
| Bronze and schema | Registered files and weather, documented three header eras and source gaps. | Unknown schemas became explicit failures; the newer era lacks membership and earlier station IDs. |
| Silver | Added or refined cleaning, chunked processing, validation, deduplication, Parquet and timezone handling. | Large files and missing boundary weather required disk-backed state and careful conversion. |
| Gold and provenance | Loaded marts, tested reload counts and reconciled MongoDB projections. | Fixed all-null SQL typing and rebuilt ambiguous DQ provenance; hourly weather remains notebook-only. |
| Drift and orchestration | Compared real seasons and added reproducible drift reporting and failure signaling. | Cross-era station mix was not comparable; different coverage limits interpretation. |
| Deployment preparation | Explored VM and container options, secrets, bucket mounting and runtime behavior. | GCS read-only access and then SQLite FUSE journal errors led to local staging; image rebuild was necessary. |
| 2026-12-19 | Direct Cloud Run execution `mobilite-etl-6wbdt`. | Recorded success with the updated deployment. |
| 2026-12-20 | VM cron demonstrations, Scheduler-triggered Cloud Run run, and isolated fake-header tests. | Both paths produced success and failure evidence; Cloud Scheduler demo paused. |
| After deployment evidence, exact dates not established | Completed architecture, limitations, executive summary and README; student reported the local test suite. | Fresh-clone trial, first recurring VM run and ongoing operational hardening remain unverified. |

### Documentation discrepancies to keep in mind

- Early parts of [readme_draft.md](readme_draft.md) describe provenance as
  pending; later evidence and current code show it was added. Older schedule or
  failure-test statements are superseded by later notebook evidence.
- The [Dockerfile](Dockerfile) comment suggests Bronze is downloaded at runtime,
  but the orchestrator does not automatically invoke the downloader.
- The [deployment guide](docs/deploy_guide.md) contains older sample, cron
  year-boundary, GCS and operational-log assumptions; actual pipeline run logs
  are in MongoDB or its JSONL fallback, not an asserted `ops.pipeline_runs`
  table. Consult the current code and recorded configuration before reuse.
- Earlier month-filtering and GCS-entrypoint work in another workspace variant,
  and a withdrawn automatic-scheduling module, must not be mistaken for this
  repository's final behavior.
- The notebook comparison table omits exact VM counts even though its earlier VM
  evidence section records them. This document uses the more specific evidence
  and still treats matching counts as weaker than row-level verification.
