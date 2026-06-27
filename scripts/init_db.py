"""Bootstrap script: create all MongoDB indexes idempotently (PLAN Fase 1).

Run from the project root:

    python -m scripts.init_db

Idempotent: running it repeatedly leaves the index set unchanged.
"""

from __future__ import annotations

import asyncio

from src.config.logging import configure_logging, get_logger
from src.config.settings import get_settings
from src.database.indexes import ensure_indexes
from src.database.mongodb import mongo_lifespan


async def main() -> None:
    settings = get_settings()
    configure_logging(settings.log_level)
    logger = get_logger("scripts.init_db")

    async with mongo_lifespan(settings) as db:
        created = await ensure_indexes(db)

    total = sum(len(names) for names in created.values())
    logger.info("init_db_done", collections=list(created), total_indexes=total)


if __name__ == "__main__":
    asyncio.run(main())
