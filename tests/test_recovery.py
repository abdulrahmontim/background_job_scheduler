import os
import uuid
from datetime import datetime, timezone

import pytest
import pytest_asyncio
from sqlalchemy import select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.database import Base, engine as sqlite_engine
from app.models.job import Job, JobStatus
from app.worker.recovery import WorkerPresence

POSTGRES_URL = os.getenv("TEST_POSTGRES_URL")
needs_postgres = pytest.mark.skipif(not POSTGRES_URL, reason="TEST_POSTGRES_URL is not set")


@pytest_asyncio.fixture
async def postgres():
    """Two engines on one database: one for each pretend worker process."""
    first, second = create_async_engine(POSTGRES_URL), create_async_engine(POSTGRES_URL)
    async with first.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)
    yield first, second
    async with first.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await first.dispose()
    await second.dispose()


async def add_jobs(engine, *statuses):
    async with async_sessionmaker(engine)() as session:
        session.add_all(
            Job(id=uuid.uuid4(), type=status.name, payload={}, status=status, scheduled_at=datetime.now(timezone.utc))
            for status in statuses
        )
        await session.commit()


async def statuses_by_type(engine) -> dict:
    async with async_sessionmaker(engine)() as session:
        return dict((await session.execute(select(Job.type, Job.status))).all())


@pytest.mark.asyncio
async def test_only_processing_jobs_are_rescued():
    await add_jobs(sqlite_engine, *JobStatus)
    presence = WorkerPresence(sqlite_engine)

    assert await presence.start() == 1
    await presence.stop()

    after = await statuses_by_type(sqlite_engine)
    assert after.pop("PROCESSING") == JobStatus.PENDING
    assert all(status.name == original for original, status in after.items())


@needs_postgres
@pytest.mark.asyncio
async def test_second_worker_does_not_steal_jobs_from_a_live_one(postgres):
    first, second = WorkerPresence(postgres[0]), WorkerPresence(postgres[1])
    await first.start()
    await add_jobs(postgres[0], JobStatus.PROCESSING)

    assert await second.start() == 0
    assert (await statuses_by_type(postgres[0]))["PROCESSING"] == JobStatus.PROCESSING

    await first.stop()
    await second.stop()


@needs_postgres
@pytest.mark.asyncio
async def test_jobs_are_rescued_once_the_other_worker_is_gone(postgres):
    first, second = WorkerPresence(postgres[0]), WorkerPresence(postgres[1])
    await first.start()
    await add_jobs(postgres[0], JobStatus.PROCESSING)
    await first.stop()

    assert await second.start() == 1

    await second.stop()
