"""Index specifications are well-formed (PLAN 4.1 / 4.2 / 4.3).

These tests inspect the IndexModel specs without touching a database. Real
idempotent creation against MongoDB is exercised by ``scripts.init_db`` and the
integration tests.
"""

from __future__ import annotations

from src.database.indexes import (
    INDEX_SPECS,
    earthquake_index_models,
    metric_index_models,
    report_index_models,
)


def _names(models):
    return {m.document["name"] for m in models}


def test_earthquake_indexes_present():
    names = _names(earthquake_index_models())
    assert names == {
        "uniq_event_id",
        "event_time_desc",
        "magnitude_asc",
        "event_time_magnitude",
        "geo_2dsphere",
    }


def test_event_id_index_is_unique():
    models = {m.document["name"]: m.document for m in earthquake_index_models()}
    assert models["uniq_event_id"].get("unique") is True


def test_geo_index_is_2dsphere():
    models = {m.document["name"]: m.document for m in earthquake_index_models()}
    assert models["geo_2dsphere"]["key"]["geo"] == "2dsphere"


def test_metric_and_report_indexes():
    assert _names(metric_index_models()) == {"window_start_asc"}
    assert _names(report_index_models()) == {"report_date_asc"}


def test_index_specs_cover_three_collections():
    assert set(INDEX_SPECS) == {"earthquakes", "metrics", "hourly_reports"}
