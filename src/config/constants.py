"""Project-wide constants: collection names and magnitude buckets (PLAN 4.4).

Kept free of I/O so it can be imported anywhere (models, services, tests).
"""

from __future__ import annotations

from enum import Enum

# --- MongoDB collection names ---
COLLECTION_EARTHQUAKES = "earthquakes"
COLLECTION_METRICS = "metrics"
COLLECTION_HOURLY_REPORTS = "hourly_reports"


class MagnitudeBucket(str, Enum):
    """Magnitude classification buckets defined by the candidate (PLAN 4.4)."""

    MICRO = "micro"  # < 2.0
    MENOR = "menor"  # 2.0 - 3.9
    LIGERO = "ligero"  # 4.0 - 4.9
    MODERADO = "moderado"  # 5.0 - 5.9
    FUERTE = "fuerte"  # 6.0 - 6.9
    MAYOR = "mayor"  # >= 7.0


# Ordered bucket keys (stable order for metrics documents and reports).
BUCKET_KEYS: tuple[str, ...] = tuple(b.value for b in MagnitudeBucket)


def magnitude_bucket(magnitude: float) -> MagnitudeBucket:
    """Classify a magnitude into its bucket (PLAN 4.4).

    Boundaries are inclusive on the lower edge, e.g. ``4.0`` -> ``ligero``.
    """
    if magnitude < 2.0:
        return MagnitudeBucket.MICRO
    if magnitude < 4.0:
        return MagnitudeBucket.MENOR
    if magnitude < 5.0:
        return MagnitudeBucket.LIGERO
    if magnitude < 6.0:
        return MagnitudeBucket.MODERADO
    if magnitude < 7.0:
        return MagnitudeBucket.FUERTE
    return MagnitudeBucket.MAYOR


def empty_buckets() -> dict[str, int]:
    """Return a fresh ``{bucket: 0}`` mapping with all buckets at zero."""
    return dict.fromkeys(BUCKET_KEYS, 0)
