"""Metrics endpoints (PLAN 6.4): hourly windows (latest or range)."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query

from src.api.deps import CacheDep, MetricRepoDep
from src.metadata.schemas import MetricOut
from src.metadata.validators import DEFAULT_WINDOW_LIMIT, MAX_WINDOW_LIMIT

router = APIRouter(prefix="/metrics", tags=["metrics"])


@router.get("", response_model=list[MetricOut])
async def list_metrics(
    repo: MetricRepoDep,
    cache: CacheDep,
    start: Annotated[datetime | None, Query(description="ISO 8601 inclusive")] = None,
    end: Annotated[datetime | None, Query(description="ISO 8601 exclusive")] = None,
    limit: Annotated[int, Query(ge=1, le=MAX_WINDOW_LIMIT)] = DEFAULT_WINDOW_LIMIT,
) -> list[dict]:
    """Return hourly metric windows, newest first (optionally within a range)."""
    key = f"metrics:list:{start.isoformat() if start else ''}:{end.isoformat() if end else ''}:{limit}"
    cached = await cache.get_json(key)
    if cached is not None:
        return cached

    windows = await repo.find(start=start, end=end, limit=limit)
    data = [MetricOut.model_validate(w).model_dump(mode="json") for w in windows]
    await cache.set_json(key, data)
    return data


@router.get("/{window}", response_model=MetricOut)
async def get_metric(window: str, repo: MetricRepoDep) -> MetricOut:
    """Return a single hourly window (e.g. ``2026-06-17T10``); 404 if missing."""
    metric = await repo.get_window(window)
    if metric is None:
        raise HTTPException(status_code=404, detail="Metric window not found")
    return MetricOut.model_validate(metric)
