# Common image for the API and the worker services (ingestion, processing).
# The concrete process is selected via the `command` in docker-compose.
FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PYTHONPATH=/app

WORKDIR /app

# Install dependencies first to leverage Docker layer caching.
COPY requirements.txt ./
RUN pip install --no-cache-dir -r requirements.txt

# Application code.
COPY src ./src
COPY scripts ./scripts

# Run as a non-root user.
RUN useradd --create-home --uid 10001 appuser
USER appuser

# Default to the ingestion worker; overridden per service in compose.
CMD ["python", "-m", "src.workers.ingestion_main"]
