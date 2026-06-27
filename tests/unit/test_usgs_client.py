"""USGS client: parsing and retry behaviour with a mocked transport (PLAN 6.1)."""

from __future__ import annotations

import httpx
import pytest
from src.clients.usgs_client import USGSClient

FEED_URL = "https://example.test/all_hour.geojson"

GEOJSON = {
    "type": "FeatureCollection",
    "features": [
        {
            "id": "us1",
            "properties": {"mag": 4.2, "place": "X of California", "time": 1750156200000},
            "geometry": {"type": "Point", "coordinates": [-120.1, 35.4, 10.0]},
        }
    ],
}


def _client(handler) -> USGSClient:
    transport = httpx.MockTransport(handler)
    http = httpx.AsyncClient(transport=transport)
    return USGSClient(FEED_URL, backoff_base=0.0, max_retries=3, client=http)


async def test_fetch_features_returns_features():
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json=GEOJSON)

    client = _client(handler)
    features = await client.fetch_features()
    assert len(features) == 1
    assert features[0]["id"] == "us1"
    await client.aclose()


async def test_fetch_features_empty_when_no_features():
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"features": []})

    client = _client(handler)
    assert await client.fetch_features() == []
    await client.aclose()


async def test_retries_then_succeeds():
    calls = {"n": 0}

    async def handler(request: httpx.Request) -> httpx.Response:
        calls["n"] += 1
        if calls["n"] < 3:
            raise httpx.ConnectError("boom", request=request)
        return httpx.Response(200, json=GEOJSON)

    client = _client(handler)
    features = await client.fetch_features()
    assert len(features) == 1
    assert calls["n"] == 3  # 2 failures + 1 success
    await client.aclose()


async def test_retries_exhausted_raises():
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503)

    client = _client(handler)
    with pytest.raises(httpx.HTTPStatusError):
        await client.fetch_features()
    await client.aclose()
