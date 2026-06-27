"""Daily Parquet export DAG (PLAN 9 — L4, capa Bronze).

Exports ``earthquakes`` to Parquet partitioned by day
(``data/parquet/event_date=YYYY-MM-DD/``). Idempotent per partition
(``existing_data_behavior="delete_matching"``), so re-running a day replaces it.
The files are queryable with DuckDB/pandas/pyarrow.
"""

from __future__ import annotations

import logging
import os
from datetime import UTC, datetime, timedelta

import pyarrow as pa
import pyarrow.parquet as pq
import pymongo
from airflow.decorators import dag, task

log = logging.getLogger("airflow.task")

COLLECTION_EARTHQUAKES = "earthquakes"
OUTPUT_ROOT = os.environ.get("PARQUET_OUTPUT_DIR", "/opt/airflow/data/parquet")
EXPORT_LOOKBACK_DAYS = int(os.environ.get("PARQUET_LOOKBACK_DAYS", "30"))


@dag(
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["earthquakes", "analytics"],
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
)
def parquet_export():
    @task
    def export() -> dict:
        since = datetime.now(UTC) - timedelta(days=EXPORT_LOOKBACK_DAYS)
        client = pymongo.MongoClient(os.environ["MONGO_URI"])
        try:
            db = client[os.environ.get("MONGO_DB", "quipux_sismos")]
            cursor = db[COLLECTION_EARTHQUAKES].find(
                {"event_time": {"$gte": since}},
                {
                    "_id": 0,
                    "event_id": 1,
                    "magnitude": 1,
                    "region": 1,
                    "latitude": 1,
                    "longitude": 1,
                    "depth": 1,
                    "event_time": 1,
                },
            )
            rows = list(cursor)
        finally:
            client.close()

        if not rows:
            log.info("parquet_export_empty since=%s", since.isoformat())
            return {"rows": 0, "partitions": 0}

        for row in rows:
            event_time = row["event_time"]
            row["event_time"] = event_time.isoformat()
            row["event_date"] = event_time.strftime("%Y-%m-%d")

        table = pa.Table.from_pylist(rows)
        os.makedirs(OUTPUT_ROOT, exist_ok=True)
        pq.write_to_dataset(
            table,
            root_path=OUTPUT_ROOT,
            partition_cols=["event_date"],
            existing_data_behavior="delete_matching",
        )

        partitions = sorted({row["event_date"] for row in rows})
        log.info("parquet_export_done rows=%s partitions=%s", len(rows), partitions)
        return {"rows": len(rows), "partitions": len(partitions)}

    export()


parquet_export()
