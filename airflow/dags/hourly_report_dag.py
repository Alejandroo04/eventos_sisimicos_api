"""Hourly report DAG (PLAN 6.5).

Aggregates the previous full hour of ``earthquakes`` and writes one document to
``hourly_reports``. The upsert is keyed on the window (``_id``), so re-runs are
idempotent (no duplicates). Uses sync PyMongo: Airflow tasks are synchronous.

Self-contained on purpose (kept decoupled from the async app). The collection
names mirror ``src/config/constants.py``; ``region`` is already computed at
ingestion, so ``top_locations`` is just its frequency ranking.
"""

from __future__ import annotations

import logging
import os
from collections import Counter
from datetime import UTC, datetime, timedelta

import pymongo
from airflow.decorators import dag, task

log = logging.getLogger("airflow.task")

COLLECTION_EARTHQUAKES = "earthquakes"
COLLECTION_HOURLY_REPORTS = "hourly_reports"
WINDOW_FORMAT = "%Y-%m-%dT%H"


@dag(
    schedule="@hourly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["earthquakes"],
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
)
def hourly_report():
    @task
    def build_report() -> dict:
        client = pymongo.MongoClient(os.environ["MONGO_URI"])
        try:
            db = client[os.environ.get("MONGO_DB", "quipux_sismos")]

            window_start = (datetime.now(UTC) - timedelta(hours=1)).replace(
                minute=0, second=0, microsecond=0
            )
            window_end = window_start + timedelta(hours=1)
            window_key = window_start.strftime(WINDOW_FORMAT)

            pipeline = [
                {
                    "$match": {
                        "event_time": {"$gte": window_start, "$lt": window_end},
                        "magnitude": {"$ne": None},
                    }
                },
                {
                    "$group": {
                        "_id": None,
                        "total_events": {"$sum": 1},
                        "average_magnitude": {"$avg": "$magnitude"},
                        "max_magnitude": {"$max": "$magnitude"},
                        "regions": {"$push": "$region"},
                    }
                },
            ]
            agg = list(db[COLLECTION_EARTHQUAKES].aggregate(pipeline))

            if agg:
                row = agg[0]
                regions = [r for r in row.get("regions", []) if r]
                top_locations = [name for name, _ in Counter(regions).most_common(3)]
                total_events = row["total_events"]
                average = row["average_magnitude"]
                average_magnitude = round(average, 2) if average is not None else None
                max_magnitude = row["max_magnitude"]
            else:
                total_events, average_magnitude, max_magnitude, top_locations = 0, None, None, []

            doc = {
                "_id": window_key,
                "window": window_key,
                "report_date": window_start,
                "total_events": total_events,
                "average_magnitude": average_magnitude,
                "max_magnitude": max_magnitude,
                "top_locations": top_locations,
                "generated_at": datetime.now(UTC),
            }

            # Idempotent: re-running the same window replaces the document.
            db[COLLECTION_HOURLY_REPORTS].replace_one({"_id": window_key}, doc, upsert=True)
            log.info(
                "hourly_report_written window=%s total_events=%s top=%s",
                window_key,
                total_events,
                top_locations,
            )
            return {"window": window_key, "total_events": total_events}
        finally:
            client.close()

    build_report()


hourly_report()
