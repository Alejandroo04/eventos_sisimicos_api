"""Report endpoints (PLAN 6.4): hourly reports (latest or range) + detail."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, HTTPException, Query

from src.api.deps import ReportRepoDep
from src.metadata.schemas import ReportOut
from src.metadata.validators import DEFAULT_WINDOW_LIMIT, MAX_WINDOW_LIMIT

router = APIRouter(prefix="/reports", tags=["reports"])


@router.get("", response_model=list[ReportOut])
async def list_reports(
    repo: ReportRepoDep,
    start: Annotated[datetime | None, Query(description="ISO 8601 inclusive")] = None,
    end: Annotated[datetime | None, Query(description="ISO 8601 exclusive")] = None,
    limit: Annotated[int, Query(ge=1, le=MAX_WINDOW_LIMIT)] = DEFAULT_WINDOW_LIMIT,
) -> list[ReportOut]:
    """Return hourly reports, newest first (optionally within a range)."""
    reports = await repo.find(start=start, end=end, limit=limit)
    return [ReportOut.model_validate(r) for r in reports]


@router.get("/{report_date}", response_model=ReportOut)
async def get_report(report_date: str, repo: ReportRepoDep) -> ReportOut:
    """Return a single report by window key (e.g. ``2026-06-17T10``); 404 if missing."""
    report = await repo.get_by_date(report_date)
    if report is None:
        raise HTTPException(status_code=404, detail="Report not found")
    return ReportOut.model_validate(report)
