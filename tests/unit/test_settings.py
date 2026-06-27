"""Settings load from environment with validation (PLAN 7)."""

from __future__ import annotations

from src.config.settings import Settings


def test_defaults_present():
    s = Settings(_env_file=None)
    assert s.mongo_db == "quipux_sismos"
    assert s.poll_interval_seconds == 180
    assert s.events_stream == "earthquakes:new"


def test_env_overrides(monkeypatch):
    monkeypatch.setenv("MONGO_DB", "test_db")
    monkeypatch.setenv("POLL_INTERVAL_SECONDS", "60")
    monkeypatch.setenv("CACHE_TTL_SECONDS", "10")
    s = Settings(_env_file=None)
    assert s.mongo_db == "test_db"
    assert s.poll_interval_seconds == 60
    assert s.cache_ttl_seconds == 10
