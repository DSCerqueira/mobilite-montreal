# Mobilité Montréal — BIXI and weather data pipeline

This project processes BIXI open trip data and Open-Meteo weather through Bronze,
Silver, and Gold layers. Silver rides and weather are stored as Parquet; Gold marts
are loaded into PostgreSQL or a local SQLite fallback.

- [Pipeline architecture](docs/pipeline_architecture.svg)
- [Limitations and data to collect](docs/LIMITATIONS.md)
- [Executive summary](docs/executive_summary.md)
- [Interview questions](docs/interview_questions.md)
- [AI assistant usage](docs/ai_assistant_usage.md)
- [Detailed implementation and run evidence](readme_draft.md)
- [Deployment guide](docs/deploy_guide.md) — examples require adaptation; see the
  actual configuration and limitations below.

## Architecture

```text
BIXI ZIP/CSV ──> Bronze files ───────────────┐
                                             ├─> Silver Parquet ─> Gold marts ─> SQL / reports
Open-Meteo ────> Bronze JSON + MongoDB ──────┘                    PostgreSQL
                   ↑ manifests, logs, DQ

VM cron or Cloud Scheduler ──> pipeline execution ──> status and logs
Silver Parquet ──> optional drift report ──> MongoDB and PostgreSQL ops tables
```

In the Cloud Run deployment, the existing GCS bucket is mounted at `/app/data`.
SQLite staging and journals use the ephemeral container-local `/tmp/etl`, not GCS
FUSE. On the VM, files are local. MongoDB stores manifests, raw weather, and
operational documents, not all ride records.

## Fresh-clone quick start

**Prerequisites:** Git, Python 3.12, internet access to install dependencies, and
enough disk space for real data and processing. The Docker image uses Python 3.12.
Real season files are large; a full run can take substantial time and additional
space. No sample archive or instructor solution is included, and `data/` and
credentials are not included in the repository.

From a terminal, clone the repository and work from its root:

```powershell
git clone https://github.com/DSCerqueira/mobilite-montreal.git
cd mobilite-montreal
python -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -r requirements.txt
python -m pytest -q
```

On macOS/Linux, use `python3 -m venv .venv` and `source .venv/bin/activate`
instead of the Windows activation command. If PowerShell blocks activation, use
the virtual environment's Python directly, for example
`.\.venv\Scripts\python.exe -m pytest -q`.

The tests do not require the missing course sample; a test requiring undistributed
ground truth is skipped when that file is absent. A fresh clone should not contain
a `.env` file or database credentials. For an isolated local exercise, ensure
`MONGODB_URI` and `DATABASE_URL` are also unset in the shell; the pipeline otherwise
may connect to the stores named by those variables.

**Classmate fresh-clone verification: pending.** A separate reviewer should follow
these instructions after the intended changes have been committed and pushed, and
record the commit, OS, Python version, test results, and any problems. Do not copy
someone else's credentials or point an experiment at production databases.

## Run on real data

Run these commands from the repository root, not from `notebooks/`:

```powershell
python -m src.download_bixi --list
python -m src.download_bixi --seasons 2021 2023 2024
python -m src.run_pipeline --season 2021 --month 6
```

The first command lists discoverable seasons. If a season is not listed, the
downloader prints a warning; verify that its CSV exists under
`data/bronze/bixi/<season>/` before continuing. BIXI page layout and availability
can change. Downloading and extracting the files consumes significant bandwidth
and disk space; an interrupted ZIP may need inspection before retrying.

The example runs locally without credentials, fetches June weather, processes the
**entire 2021 rides file**, and refreshes June Gold marts and the season-wide
hourly profile. It writes to local JSONL and SQLite fallbacks, not MongoDB/Neon.
When credentials are configured, runs can modify remote stores; use a separate
test database and `--require-remote-stores` when remote storage is required.
`--month` limits weather and monthly Gold, not the annual ride-file processing.
The pipeline does not automatically download missing BIXI data.

To reproduce the other seasons, download their CSVs and run each requested season
and month. Full-season Gold loading requires Silver weather for **every** month
with Silver rides; the default weather fetch covers April–November, which may not
cover all observed months. Prepare the missing weather partitions before a
full-season load. Drift requires Silver data for both seasons and writes its
report to the configured operational stores:

```powershell
python -m src.run_pipeline --drift 2021 2023
```

The notebook walkthrough is [pipeline_walkthrough.ipynb](notebooks/pipeline_walkthrough.ipynb).
Start Jupyter from the repository root with `python -m jupyter lab`, open the
notebook, and review each cell before running it: some cells download data,
replace Gold partitions, or interact with cloud services. A notebook kernel may
start in `notebooks/`; use the project root as the working directory for module
commands.

## Optional remote stores

Create a private `.env` file at the repository root only if using your own MongoDB
Atlas and Neon databases. Set `MONGODB_URI` and `DATABASE_URL` there; the latter
must be a SQLAlchemy-compatible PostgreSQL URL using the installed psycopg driver.
Do not commit, display, or share credentials. Environment variables already set
in the shell take precedence over `.env`.

Apply [sql/schema.sql](sql/schema.sql) to a **new test PostgreSQL database** using
your database's SQL editor or `psql` before a remote Gold load. The PostgreSQL
tables must exist; they are not automatically created by the Gold loader. Configure
database networking and permissions separately. For real remote runs, add
`--require-remote-stores` to stop if MongoDB or PostgreSQL is unavailable. Without
this flag, unavailable remote stores can fall back to local JSONL or SQLite.

## Design decisions

| Choice | Alternative rejected | Reason |
|---|---|---|
| Parquet for Silver rides | Store every ride in MongoDB | Partitioned columnar files support large analytical scans; MongoDB holds metadata, weather, and operational documents. |
| Transactional delete-insert for Gold mart partitions | Upsert only | Replacing a complete partition also removes stale aggregates. Operational metadata uses keyed upserts separately. |
| Stop on unknown schema or hard quality-gate failure | Skip the file | A visible failure avoids silently reporting an incomplete dataset. Earlier processing in a run may already have written data. |
| Normalized station names for the newer era | Invent station codes | The newer source lacks the earlier code field; names are imperfect and cross-era station identity is not assumed. |
| PSI bands plus supporting KS statistics | A single binary significance test | Bands aid review of distribution change; they are heuristics, not proof of cause or absence of change. |

## Deployment and evidence

| | Path A: VM + cron | Path B: Cloud Run + Scheduler |
|---|---|---|
| Setup | Install Python and dependencies, place data and secrets on VM, configure cron. | Build image, configure job, secrets and GCS mount, then configure Scheduler. |
| June 2024 evidence | Two cron runs exited 0 with matching Gold counts. | Scheduler-triggered execution `mobilite-etl-hd786` succeeded with exit 0 and matching before/after Gold counts. |
| Failure evidence | Isolated fake-header cron run exited 1. | Separate fake-header test job exited 1 without production mounts or database secrets. |
| Current schedule evidence | Monthly previous-month schedule configured; its first recurring run was not yet observed. | Temporary demonstration schedule was paused; no permanent monthly schedule is active. |
| Operations | VM remains running and can incur costs; inspect cron logs. Host Python or dependency changes can affect runs. | Jobs run when triggered; inspect execution and container logs. The image isolates Python dependencies, but requires rebuild/redeploy for changes. |

Count comparisons do not prove row-by-row equality. The recurring VM schedule
does not download source files, reliably detect a missing month in an annual
file, or backfill late data automatically. The Cloud Run test used fixed June
2024 arguments. No alert policy or fresh-clone classmate test is claimed.
See the [detailed evidence](readme_draft.md) and
[limitations](docs/LIMITATIONS.md) before relying on the results.

## Sources, privacy, and contribution

- **BIXI Montréal:** [historical trip data](https://donnees.montreal.ca/en/dataset/bixi-historique-des-deplacements),
  [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/); attribute BIXI Montréal.
- **Open-Meteo:** [historical weather API](https://open-meteo.com/en/docs/historical-weather-api),
  [CC BY 4.0](https://open-meteo.com/en/licence); attribute Open-Meteo and check
  applicable upstream attribution and usage terms.
- **Privacy / Québec Law 25:** this project uses published trip data and does not
  request rider names or personal identifiers. Derived ride keys and timestamps
  are not proof that re-identification is impossible. Review privacy obligations,
  licensing, access controls, and retention before adding or sharing data; this is
  not a legal compliance determination.

| Contributor | Contribution |
|---|---|
| Project owner | Project investigation, execution, evidence collection, and review. |
| GitHub Copilot | AI assistance with code, troubleshooting, and documentation; outputs require human review. |

The project owner should confirm the contribution details and add any other
contributors before submission.
