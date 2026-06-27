"""Report endpoints (PLAN 6.4): hourly reports (latest or range) + detail."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query

from src.api.deps import CacheDep, ReportRepoDep
from src.metadata.schemas import ReportOut
from src.metadata.validators import DEFAULT_WINDOW_LIMIT, MAX_WINDOW_LIMIT

router = APIRouter(prefix="/reports", tags=["reports"])


@router.get("", response_model=list[ReportOut])
async def list_reports(
    repo: ReportRepoDep,
    cache: CacheDep,
    start: Annotated[datetime | None, Query(description="ISO 8601 inclusive")] = None,
    end: Annotated[datetime | None, Query(description="ISO 8601 exclusive")] = None,
    limit: Annotated[int, Query(ge=1, le=MAX_WINDOW_LIMIT)] = DEFAULT_WINDOW_LIMIT,
) -> list[dict]:
    """Return hourly reports, newest first (optionally within a range)."""
    key = f"reports:list:{start.isoformat() if start else ''}:{end.isoformat() if end else ''}:{limit}"
    cached = await cache.get_json(key)
    if cached is not None:
        return cached

    reports = await repo.find(start=start, end=end, limit=limit)
    data = [ReportOut.model_validate(r).model_dump(mode="json") for r in reports]
    await cache.set_json(key, data)
    return data


@router.get("/{report_date}", response_model=ReportOut)
async def get_report(report_date: str, repo: ReportRepoDep) -> ReportOut:
    """Return a single report by window key (e.g. ``2026-06-17T10``); 404 if missing."""
    report = await repo.get_by_date(report_date)
    if report is None:
        raise HTTPException(status_code=404, detail="Report not found")
    return ReportOut.model_validate(report)
