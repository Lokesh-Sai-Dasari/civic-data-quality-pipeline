# Not built or run on the author's machine (Docker is not installed there).
FROM python:3.12-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIPELINE_DATA_DIR=/data \
    PIPELINE_DB=/data/civic.db

WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY pipeline/ pipeline/
COPY config/ config/
COPY ref/ ref/
COPY scripts/ scripts/

RUN useradd --create-home --uid 1000 app && mkdir -p /data && chown app /data
USER app
VOLUME ["/data"]
EXPOSE 8000

# Default: serve the read-only API. The compose file runs the pipeline job separately.
CMD ["python", "-m", "pipeline", "serve", "--host", "0.0.0.0", "--port", "8000"]
