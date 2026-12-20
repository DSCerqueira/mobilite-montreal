# Deploying the pipeline on GCP — two paths

The pipeline is a **batch job**: it runs, processes new files and weather for a month, loads the marts, writes its run log, and exits with code 0 (ok) or 1 (stopped by a quality gate or schema drift). That exit code is what the scheduler alerts on.
Use `--require-remote-stores` for scheduled or real-data runs: it stops before pipeline
processing if MongoDB or PostgreSQL is unavailable instead of using local fallbacks.
The flag is optional so explicitly local workflows retain their existing behavior.

Prerequisites: a GCP project with billing, `gcloud` authenticated, `MONGODB_URI` and `DATABASE_URL` working locally (`python -m src.run_pipeline --sample` succeeds), and the sample data pushed to a bucket:

```bash
gcloud storage buckets create gs://<project>-mobilite --location=northamerica-northeast1
gcloud storage cp -r data/bronze/bixi data/bronze/weather gs://<project>-mobilite/bronze/
```

## Path A — without Docker: Compute Engine VM + cron

```bash
gcloud compute instances create mobilite-etl --machine-type=e2-medium --zone=northamerica-northeast1-a \
  --image-family=debian-12 --image-project=debian-cloud --scopes=storage-ro
gcloud compute ssh mobilite-etl --zone=northamerica-northeast1-a
# on the VM
sudo apt-get update && sudo apt-get install -y python3-venv git
git clone https://github.com/<you>/<repo>.git && cd <repo>
python3 -m venv .venv && source .venv/bin/activate && pip install -r requirements.txt
cat > .env <<EOF
MONGODB_URI=...
DATABASE_URL=...
EOF
gcloud storage cp -r gs://<project>-mobilite/bronze/* data/bronze/      # pull raw files
python -m src.run_pipeline --sample --require-remote-stores             # first full run
# schedule: 1st of every month at 06:15, log to data/logs
crontab -e
# 15 6 1 * * cd /home/$USER/<repo> && .venv/bin/python -m src.run_pipeline --season $(date +\%Y) --month $(date -d "last month" +\%m) --require-remote-stores >> data/logs/cron.log 2>&1
```

What you had to do by hand: install Python, clone, create the venv, write the `.env`, pull the data, edit the crontab, and remember that the VM costs money 24/7 even though the job runs 15 minutes a month. Note each of these in the comparison table.

## Path B — with Docker: Cloud Run Job + Cloud Scheduler

```bash
gcloud services enable run.googleapis.com artifactregistry.googleapis.com cloudscheduler.googleapis.com secretmanager.googleapis.com
# secrets
printf '%s' "$MONGODB_URI"  | gcloud secrets create mobilite-mongo --data-file=-
printf '%s' "$DATABASE_URL" | gcloud secrets create mobilite-pg    --data-file=-
# build + create the job (source build: Cloud Build uses the Dockerfile)
gcloud run jobs deploy mobilite-etl --source . --region northamerica-northeast1 \
  --set-secrets MONGODB_URI=mobilite-mongo:latest,DATABASE_URL=mobilite-pg:latest \
  --set-env-vars GCS_BUCKET=<project>-mobilite \
  --args="--season,2024,--month,6,--require-remote-stores" --task-timeout=30m --memory=2Gi --max-retries=1
gcloud run jobs execute mobilite-etl --region northamerica-northeast1 --wait   # run once, watch the logs
# schedule: 1st of every month 06:15 (Montréal time)
gcloud scheduler jobs create http mobilite-etl-monthly --location northamerica-northeast1 \
  --schedule="15 6 1 * *" --time-zone="America/Toronto" \
  --uri="https://northamerica-northeast1-run.googleapis.com/apis/run.googleapis.com/v1/namespaces/<project>/jobs/mobilite-etl:run" \
  --http-method POST --oauth-service-account-email <project-number>-compute@developer.gserviceaccount.com
```

The container is built once, runs only when triggered, scales to zero, and the secrets never touch the image. Exit code 1 marks the execution as failed in the console; add an alerting policy on `run.googleapis.com/job/completed_execution_count` with `result=failed`.

Bronze files in the container: the job's disk is ephemeral. Either download the month's file at run time (`src/download_bixi.py`) or mount / copy from the bucket (`gcloud storage cp` in an entrypoint script, or `gcsfuse`). Say which you chose and why in the README.

The container sets `ETL_TEMP_DIR=/tmp/etl`, so Silver and Gold staging files, including
SQLite databases and journals, are created outside the GCS mount. Completed Silver
Parquet files are copied to the mounted destination after validation. On Cloud Run,
the writable container filesystem uses task memory: allow for the complete season's
staging files as well as application memory, or the task may run out of memory.
The required capacity and runtime must be measured for the chosen season. Without
`ETL_TEMP_DIR`, local runs retain their existing staging location under `data/silver`.
The pipeline does not automatically upload Bronze files based on `GCS_BUCKET`.

## Comparison table to fill in (README)

| | Path A (VM + cron) | Path B (Cloud Run Job + Scheduler) |
|---|---|---|
| Steps done by hand | | |
| Time to redeploy after a code change | | |
| What runs when nothing is scheduled (and what it costs) | | |
| Where the secrets live | | |
| How you know a run failed | | |
| What breaks if Python or a library is upgraded on the host | | |

## Idempotency check (both paths)

Run the same month twice. Row counts in `gold.daily_rides` and `gold.station_day` for that month must not change, and `ops.pipeline_runs` must show two runs. If counts double, your load is append-only — fix the delete-insert.
