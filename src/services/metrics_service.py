"""Metrics logic: window + bucket classification (PLAN 4.4 / 6.3).

Pure domain logic on top of the :class:`MetricRepository` abstraction: it maps an
event to its hourly window and magnitude bucket and folds it in atomically. The
"how it is stored" lives in the repository (DIP).
"""

from __future__ import annotations

from src.config.constants import magnitude_bucket
from src.config.logging import get_logger
from src.models.earthquake import Earthquake
from src.repositories.base import MetricRepository
from src.utils.time import hour_window_key, hour_window_start

logger = get_logger(__name__)


class MetricsService:
    """Computes and persists incremental hourly metrics for events."""

    def __init__(self, repository: MetricRepository) -> None:
        self.repository = repository

    async def record(self, earthquake: Earthquake) -> None:
        """Fold one event into its hourly window (no-op if magnitude is null)."""
        if earthquake.magnitude is None:
            return

        window = hour_window_key(earthquake.event_time)
        window_start = hour_window_start(earthquake.event_time)
        bucket = magnitude_bucket(earthquake.magnitude)

        await self.repository.upsert_increment(
            window=window,
            window_start=window_start,
            magnitude=earthquake.magnitude,
            bucket=bucket,
        )
        logger.debug(
            "metric_recorded",
            event_id=earthquake.event_id,
            window=window,
            bucket=bucket.value,
        )
