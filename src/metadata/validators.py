"""Query-parameter validators for the API (PLAN 6.4).

Whitelisted enums make FastAPI reject invalid values with 422 automatically and
document the allowed options in OpenAPI.
"""

from __future__ import annotations

from enum import Enum

DEFAULT_PAGE_SIZE = 50
MAX_PAGE_SIZE = 200
DEFAULT_WINDOW_LIMIT = 24
MAX_WINDOW_LIMIT = 720  # up to 30 days of hourly windows


class SortField(str, Enum):
    """Allowed sort fields for ``/earthquakes`` (whitelist)."""

    event_time = "event_time"
    magnitude = "magnitude"


class SortOrder(str, Enum):
    """Allowed sort directions."""

    asc = "asc"
    desc = "desc"
