"""Application configuration via pydantic-settings (PLAN 2 / 7).

Single source of truth: every value is read from the environment, validated at
startup and exposed as a cached singleton. No credentials are hardcoded.
"""

from __future__ import annotations

from functools import lru_cache

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Validated runtime configuration (see ``.env.example``)."""

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )

    # --- MongoDB ---
    mongo_uri: str = "mongodb://mongodb:27017"
    mongo_db: str = "quipux_sismos"

    # --- Redis (event bus + cache) ---
    redis_url: str = "redis://redis:6379/0"

    # --- USGS feed ---
    usgs_feed_url: str = (
        "https://earthquake.usgs.gov/earthquakes/feed/v1.0/summary/all_hour.geojson"
    )
    poll_interval_seconds: int = Field(default=180, ge=10)
    usgs_request_timeout_seconds: float = Field(default=10.0, gt=0)
    usgs_max_retries: int = Field(default=3, ge=0)

    # --- Logging ---
    log_level: str = "INFO"

    # --- API ---
    api_host: str = "0.0.0.0"
    api_port: int = Field(default=8000, ge=1, le=65535)

    # --- Cache ---
    cache_ttl_seconds: int = Field(default=45, ge=0)

    # --- Observability (L2) ---
    metrics_port: int = Field(default=9001, ge=1, le=65535)

    # --- Event streams (Redis Streams, L3) ---
    events_stream: str = "earthquakes:new"
    live_stream: str = "earthquakes:live"


@lru_cache
def get_settings() -> Settings:
    """Return the cached settings singleton (validated once per process)."""
    return Settings()
