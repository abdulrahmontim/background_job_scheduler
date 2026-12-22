"""Retry everything in the dead letter queue.

Usage: uv run python -m app.scheduler.dlq_manager
"""
import asyncio

import structlog

from app.database import AsyncSessionLocal
from app.logging_config import configure_logging
from app.services.dlq_service import DLQService

logger = structlog.get_logger(__name__)


async def replay_all_dlq_jobs():
    async with AsyncSessionLocal() as session:
        jobs = await DLQService(session).retry_all()

    if not jobs:
        logger.info("The Dead Letter Queue is empty. Nothing to replay.")
        return
    logger.info(f"Replayed {len(jobs)} jobs. They are waiting for the worker.")


if __name__ == "__main__":
    configure_logging()
    asyncio.run(replay_all_dlq_jobs())
