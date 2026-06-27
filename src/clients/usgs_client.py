"""USGS feed client (PLAN 6.1).

Async ``httpx`` client with a request timeout and retries with exponential
backoff. ``fetch_features`` returns the raw GeoJSON ``features`` list; the
transformation to the domain model lives in :class:`Earthquake.from_feature`.
Each call is logged (status, number of features, latency).
"""

from __future__ import annotations

import time

import httpx
from tenacity import (
    AsyncRetrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from src.config.logging import get_logger
from src.observability.metrics import usgs_request_seconds

logger = get_logger(__name__)

# Errors worth retrying: connection/timeout issues and 5xx responses.
_RETRYABLE = (httpx.TransportError, httpx.HTTPStatusError)


class USGSClient:
    """Fetches earthquake features from the USGS GeoJSON feed."""

    def __init__(
        self,
        feed_url: str,
        *,
        timeout: float = 10.0,
        max_retries: int = 3,
        backoff_base: float = 0.5,
        client: httpx.AsyncClient | None = None,
    ) -> None:
        self.feed_url = feed_url
        self.max_retries = max(1, max_retries)
        self.backoff_base = backoff_base
        self._owns_client = client is None
        self._client = client or httpx.AsyncClient(timeout=timeout)

    async def fetch_features(self) -> list[dict]:
        """Return the ``features`` list from the feed, retrying on failure."""
        start = time.monotonic()
        response: httpx.Response | None = None

        async for attempt in AsyncRetrying(
            stop=stop_after_attempt(self.max_retries),
            wait=wait_exponential(multiplier=self.backoff_base, max=8),
            retry=retry_if_exception_type(_RETRYABLE),
            reraise=True,
        ):
            with attempt:
                response = await self._client.get(self.feed_url)
                response.raise_for_status()

        assert response is not None  # reraise=True guarantees success or raise
        elapsed = time.monotonic() - start
        usgs_request_seconds.observe(elapsed)
        data = response.json()
        features = data.get("features", [])
        logger.info(
            "usgs_fetch",
            status=response.status_code,
            features=len(features),
            latency_ms=round(elapsed * 1000, 1),
        )
        return features

    async def aclose(self) -> None:
        """Close the underlying HTTP client (only if owned by this instance)."""
        if self._owns_client:
            await self._client.aclose()

    async def __aenter__(self) -> USGSClient:
        return self

    async def __aexit__(self, *exc: object) -> None:
        await self.aclose()
