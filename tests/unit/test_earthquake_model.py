"""Earthquake model + GeoJSON->domain transform (PLAN 4.1 / 4.5 / 6.2)."""

from __future__ import annotations

from datetime import UTC, datetime

import pytest
from src.models.earthquake import Earthquake, extract_region

# Realistic USGS feature (epoch ms, [lon, lat, depth] order).
SAMPLE_FEATURE = {
    "id": "us7000xxxx",
    "properties": {
        "mag": 4.2,
        "place": "20 km NW of California",
        "time": 1750156200000,  # 2025-06-17T10:30:00Z
        "updated": 1750156260000,  # 2025-06-17T10:31:00Z
    },
    "geometry": {"type": "Point", "coordinates": [-120.12, 35.44, 10.5]},
}


def test_from_feature_maps_core_fields():
    eq = Earthquake.from_feature(SAMPLE_FEATURE)
    assert eq.event_id == "us7000xxxx"
    assert eq.magnitude == 4.2
    assert eq.location == "20 km NW of California"
    assert eq.region == "California"


def test_from_feature_respects_coordinate_order():
    # GeoJSON is [lon, lat, depth] -> must NOT be swapped (classic gotcha).
    eq = Earthquake.from_feature(SAMPLE_FEATURE)
    assert eq.longitude == -120.12
    assert eq.latitude == 35.44
    assert eq.depth == 10.5


def test_from_feature_parses_epoch_ms_to_utc():
    eq = Earthquake.from_feature(SAMPLE_FEATURE)
    assert eq.event_time == datetime(2025, 6, 17, 10, 30, tzinfo=UTC)
    assert eq.updated_at == datetime(2025, 6, 17, 10, 31, tzinfo=UTC)


def test_geo_point_is_lon_lat_for_2dsphere():
    eq = Earthquake.from_feature(SAMPLE_FEATURE)
    assert eq.geo is not None
    assert eq.geo.type == "Point"
    assert eq.geo.coordinates == [-120.12, 35.44]


def test_null_magnitude_is_allowed():
    feature = {
        "id": "us0001",
        "properties": {"mag": None, "place": "Nowhere", "time": 1750156200000},
        "geometry": {"type": "Point", "coordinates": [1.0, 2.0, 3.0]},
    }
    eq = Earthquake.from_feature(feature)
    assert eq.magnitude is None
    assert eq.updated_at is None  # missing "updated" -> None


def test_to_mongo_roundtrip_keeps_geo():
    doc = Earthquake.from_feature(SAMPLE_FEATURE).to_mongo()
    assert doc["event_id"] == "us7000xxxx"
    assert doc["geo"]["coordinates"] == [-120.12, 35.44]


@pytest.mark.parametrize(
    "place,expected",
    [
        ("20 km NW of California", "California"),
        ("100 km S of Atka, Alaska", "Atka, Alaska"),
        ("Off the coast of Chile", "Chile"),
        ("Central Alaska", "Central Alaska"),  # no " of " -> full place
        (None, None),
        ("", None),
    ],
)
def test_extract_region(place, expected):
    assert extract_region(place) == expected
