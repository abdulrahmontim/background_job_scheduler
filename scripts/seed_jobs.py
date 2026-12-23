"""Add sample email jobs to the database. For development only.

Usage: uv run python -m scripts.seed_jobs [count]
"""
import asyncio
import sys
import uuid
from datetime import datetime, timezone

import structlog

from app.database import AsyncSessionLocal
from app.logging_config import configure_logging
from app.models.job import Job, JobStatus

logger = structlog.get_logger(__name__)


async def seed_test_jobs(count: int = 5):
    """Injects fresh PENDING email jobs into the database."""
    async with AsyncSessionLocal() as session:
        now = datetime.now(timezone.utc)
        jobs = [
            Job(
                id=uuid.uuid4(),
                type="email",
                payload={"email": f"engineer_{i}@example.com", "subject": f"Concurrent Load Test {i}"},
                priority=2,
                effective_priority=2,
                scheduled_at=now,
                status=JobStatus.PENDING,
                retry_count=0,
                dependencies=[]
            ) for i in range(count)
        ]
        session.add_all(jobs)
        await session.commit()
        logger.info(f"Seeded {count} test email jobs into the database.")


if __name__ == "__main__":
    configure_logging()
    asyncio.run(seed_test_jobs(int(sys.argv[1]) if len(sys.argv) > 1 else 5))
