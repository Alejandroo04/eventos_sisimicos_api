"""Custom Prometheus metrics for ingestion and processing (PLAN 6.4 / 7 — L2).

These live in the worker process registry and are exposed via its metrics HTTP
endpoint (the API exposes its own HTTP metrics at ``/internal/metrics``).
"""

from __future__ import annotations

from prometheus_client import Counter, Histogram

# Counter names omit the ``_total`` suffix; prometheus_client appends it, so the
# scraped series are ``events_ingested_total`` / ``events_processed_total``.
events_ingested_total = Counter(
    "events_ingested",
    "USGS events processed by ingestion, by outcome",
    ["outcome"],  # new | updated | error
)

events_processed_total = Counter(
    "events_processed",
    "New events folded into hourly metrics",
)

processing_latency_seconds = Histogram(
    "processing_latency_seconds",
    "Per-event processing latency (metrics update)",
)

usgs_request_seconds = Histogram(
    "usgs_request_seconds",
    "USGS feed request latency",
)

earthquake_magnitude = Histogram(
    "earthquake_magnitude",
    "Observed earthquake magnitudes",
    buckets=(1, 2, 3, 4, 5, 6, 7, 8, float("inf")),
)
