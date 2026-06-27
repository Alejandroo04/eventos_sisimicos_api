"""Earthquake endpoints (PLAN 6.4): list with filters/sort/pagination + detail."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query

from src.api.deps import EarthquakeRepoDep
from src.metadata.schemas import EarthquakeOut, Page
from src.metadata.validators import (
    DEFAULT_PAGE_SIZE,
    MAX_PAGE_SIZE,
    SortField,
    SortOrder,
)

router = APIRouter(prefix="/earthquakes", tags=["earthquakes"])


@router.get("", response_model=Page[EarthquakeOut])
async def list_earthquakes(
    repo: EarthquakeRepoDep,
    min_magnitude: Annotated[float | None, Query(description="Minimum magnitude")] = None,
    max_magnitude: Annotated[float | None, Query(description="Maximum magnitude")] = None,
    start_time: Annotated[datetime | None, Query(description="ISO 8601 inclusive")] = None,
    end_time: Annotated[datetime | None, Query(description="ISO 8601 exclusive")] = None,
    region: Annotated[str | None, Query(description="Region substring (case-insensitive)")] = None,
    location: Annotated[
        str | None, Query(description="Location substring (case-insensitive)")
    ] = None,
    sort_by: SortField = SortField.event_time,
    order: SortOrder = SortOrder.desc,
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=MAX_PAGE_SIZE)] = DEFAULT_PAGE_SIZE,
) -> Page[EarthquakeOut]:
    """List earthquakes with filtering, whitelisted sorting and pagination."""
    items, total = await repo.find(
        min_magnitude=min_magnitude,
        max_magnitude=max_magnitude,
        start_time=start_time,
        end_time=end_time,
        region=region,
        location=location,
        sort_by=sort_by.value,
        order=order.value,
        page=page,
        page_size=page_size,
    )
    return Page[EarthquakeOut].build(
        items=[EarthquakeOut.model_validate(item) for item in items],
        total=total,
        page=page,
        page_size=page_size,
    )


@router.get("/{event_id}", response_model=EarthquakeOut)
async def get_earthquake(event_id: str, repo: EarthquakeRepoDep) -> EarthquakeOut:
    """Return a single earthquake by its USGS ``event_id`` (404 if missing)."""
    earthquake = await repo.get_by_event_id(event_id)
    if earthquake is None:
        raise HTTPException(status_code=404, detail="Earthquake not found")
    return EarthquakeOut.model_validate(earthquake)
