"""Magnitude buckets and helpers (PLAN 4.4)."""

from __future__ import annotations

import pytest
from src.config.constants import (
    BUCKET_KEYS,
    MagnitudeBucket,
    empty_buckets,
    magnitude_bucket,
)


@pytest.mark.parametrize(
    "magnitude,expected",
    [
        (0.5, MagnitudeBucket.MICRO),
        (1.99, MagnitudeBucket.MICRO),
        (2.0, MagnitudeBucket.MENOR),
        (3.9, MagnitudeBucket.MENOR),
        (4.0, MagnitudeBucket.LIGERO),
        (4.9, MagnitudeBucket.LIGERO),
        (5.0, MagnitudeBucket.MODERADO),
        (5.9, MagnitudeBucket.MODERADO),
        (6.0, MagnitudeBucket.FUERTE),
        (6.9, MagnitudeBucket.FUERTE),
        (7.0, MagnitudeBucket.MAYOR),
        (9.1, MagnitudeBucket.MAYOR),
    ],
)
def test_magnitude_bucket_boundaries(magnitude, expected):
    assert magnitude_bucket(magnitude) == expected


def test_bucket_keys_order():
    assert BUCKET_KEYS == ("micro", "menor", "ligero", "moderado", "fuerte", "mayor")


def test_empty_buckets_all_zero():
    buckets = empty_buckets()
    assert set(buckets) == set(BUCKET_KEYS)
    assert all(v == 0 for v in buckets.values())
