"""Health endpoint (PLAN 6.4): liveness + Mongo readiness."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException

from src.api.deps import DbDep
from src.metadata.schemas import HealthOut

router = APIRouter(tags=["health"])


@router.get("/health", response_model=HealthOut)
async def health(db: DbDep) -> HealthOut:
    """Return 200 when the API and MongoDB are reachable, else 503."""
    try:
        await db.command("ping")
    except Exception as exc:  # Mongo unreachable -> not ready
        raise HTTPException(status_code=503, detail="MongoDB unavailable") from exc
    return HealthOut(status="ok", mongo="up")
