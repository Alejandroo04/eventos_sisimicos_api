"""Real-time processing service (PLAN 6.3).

Consumes new earthquake events and updates incremental metrics. Events without a
magnitude are skipped (excluded from metrics, PLAN 4.5.5). An optional ``on_live``
handler is the seam for the live WebSocket stream added in Fase 8 (L3).

In Fase 3 this is invoked in-line (the ingestion service calls ``process_event``
directly); in Fase 8 it becomes an independent Redis Streams consumer. The
metrics logic does not change — that is the point of decoupling it.
"""

from __future__ import annotations

from collections.abc import Awaitable, Callable

from src.config.logging import get_logger
from src.models.earthquake import Earthquake
from src.observability.metrics import (
    earthquake_magnitude,
    events_processed_total,
    processing_latency_seconds,
)
from src.services.metrics_service import MetricsService

logger = get_logger(__name__)

LiveHandler = Callable[[Earthquake], Awaitable[None]]


class ProcessingService:
    """Processes a single new event: metrics + (optional) live broadcast."""

    def __init__(
        self,
        metrics_service: MetricsService,
        *,
        on_live: LiveHandler | None = None,
    ) -> None:
        self.metrics_service = metrics_service
        self.on_live = on_live

    async def process_event(self, earthquake: Earthquake) -> None:
        """Update metrics for an event and forward it to the live stream."""
        if earthquake.magnitude is None:
            return

        with processing_latency_seconds.time():
            await self.metrics_service.record(earthquake)

        events_processed_total.inc()
        earthquake_magnitude.observe(earthquake.magnitude)

        if self.on_live is not None:
            await self.on_live(earthquake)
