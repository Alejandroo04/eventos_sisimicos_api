"""FastAPI application (PLAN 6.4).

Lifespan opens a single Motor client (shared connection pool) and ensures
indexes; routers are mounted per resource. A handler maps MongoDB connectivity
errors to 503 so transient outages are reported consistently.
"""

from __future__ import annotations

from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse
from pymongo.errors import PyMongoError

from src.api.routes import earthquakes, health, metrics, reports
from src.config.logging import configure_logging, get_logger
from src.config.settings import get_settings
from src.database.indexes import ensure_indexes
from src.database.mongodb import mongo

logger = get_logger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    settings = get_settings()
    configure_logging(settings.log_level)
    db = mongo.connect(settings)
    await ensure_indexes(db)
    app.state.db = db
    app.state.settings = settings
    logger.info("api_started")
    try:
        yield
    finally:
        mongo.close()
        logger.info("api_stopped")


app = FastAPI(
    title="Quipux — API de eventos sísmicos",
    description="API REST sobre eventos sísmicos USGS, métricas y reportes horarios.",
    version="0.1.0",
    lifespan=lifespan,
)


@app.exception_handler(PyMongoError)
async def mongo_error_handler(request: Request, exc: PyMongoError) -> JSONResponse:
    logger.error("mongo_error", path=request.url.path, error=str(exc))
    return JSONResponse(status_code=503, content={"detail": "Database unavailable"})


app.include_router(health.router)
app.include_router(earthquakes.router)
app.include_router(metrics.router)
app.include_router(reports.router)
