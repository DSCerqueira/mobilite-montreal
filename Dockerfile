# Path B — container for Cloud Run Jobs. One run = one invocation of the pipeline.
FROM python:3.12-slim
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
ENV ETL_TEMP_DIR=/tmp/etl
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY src ./src
COPY sql ./sql
# data/ is NOT copied: bronze files are downloaded at run time into the container's ephemeral disk
# (or read from the GCS bucket). Secrets come from environment variables / Secret Manager.
ENTRYPOINT ["python", "-m", "src.run_pipeline"]
CMD ["--help"]
