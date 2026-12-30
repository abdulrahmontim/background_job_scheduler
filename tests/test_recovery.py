import asyncio
import os
import uuid
from datetime import datetime, timezone

import pytest
import pytest_asyncio
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.database import Base, engine as sqlite_engine
from app.models.job import Job, JobStatus
from app.worker.recovery import OLD_WORKER_LOCK_KEY, WorkerPresence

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


async def add_jobs(engine, *statuses, worker_id=None):
    async with async_sessionmaker(engine)() as session:
        session.add_all(
            Job(id=uuid.uuid4(), type=status.name, payload={}, status=status, scheduled_at=datetime.now(timezone.utc), worker_id=worker_id)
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


@pytest_asyncio.fixture
async def workers(postgres):
    """Two running workers. The tests call _check() instead of waiting for it."""
    first, second = (WorkerPresence(engine, interval=3600) for engine in postgres)
    await first.start()
    await second.start()
    yield first, second
    await first.stop()
    await second.stop()


async def drop_lock_connection(presence, engine):
    """End the connection from the server side, as a network failure would."""
    pid = await presence._connection.scalar(select(func.pg_backend_pid()))
    await presence._connection.commit()
    async with engine.begin() as conn:
        await conn.execute(select(func.pg_terminate_backend(pid, 5000)))


@needs_postgres
@pytest.mark.asyncio
async def test_live_worker_rescues_the_jobs_of_a_dead_one(postgres, workers):
    first, second = workers
    await add_jobs(postgres[0], *JobStatus, worker_id=first.worker_id)
    await first.stop()

    assert await second._check() == 1

    async with async_sessionmaker(postgres[0])() as session:
        job = await session.scalar(select(Job).where(Job.type == "PROCESSING"))
        assert (job.status, job.worker_id) == (JobStatus.PENDING, None)


@needs_postgres
@pytest.mark.asyncio
async def test_jobs_of_live_workers_are_left_alone(postgres, workers):
    first, second = workers
    await add_jobs(postgres[0], JobStatus.PROCESSING, worker_id=first.worker_id)

    assert await second._check() == 0
    assert await first._check() == 0, "a worker does not rescue its own jobs"

    newcomer = WorkerPresence(postgres[1])
    assert await newcomer.start() == 0
    await newcomer.stop()


@needs_postgres
@pytest.mark.asyncio
async def test_rescue_repeats_while_the_worker_runs(postgres):
    presence = WorkerPresence(postgres[0], interval=0.05)
    await presence.start()
    await add_jobs(postgres[0], JobStatus.PROCESSING, worker_id=1)

    for _ in range(100):
        await asyncio.sleep(0.05)
        if (await statuses_by_type(postgres[1]))["PROCESSING"] == JobStatus.PENDING:
            break
    else:
        pytest.fail("the job was never rescued")
    await presence.stop()


@needs_postgres
@pytest.mark.asyncio
async def test_locked_rows_are_skipped(postgres, workers):
    await add_jobs(postgres[0], JobStatus.PROCESSING, worker_id=1)

    async with async_sessionmaker(postgres[0])() as session:
        await session.scalar(select(Job).with_for_update())
        assert await workers[1]._check() == 0

    assert await workers[1]._check() == 1


@needs_postgres
@pytest.mark.asyncio
async def test_jobs_of_the_old_version_wait_for_the_old_shared_lock(postgres, workers):
    await add_jobs(postgres[0], JobStatus.PROCESSING)

    async with postgres[0].connect() as old_worker:
        await old_worker.execute(select(func.pg_advisory_lock_shared(OLD_WORKER_LOCK_KEY)))
        assert await workers[0]._check() == 0
        await old_worker.execute(select(func.pg_advisory_unlock_shared(OLD_WORKER_LOCK_KEY)))

    assert await workers[0]._check() == 1


@needs_postgres
@pytest.mark.asyncio
async def test_dropped_connection_takes_the_lock_again(postgres, workers):
    first, second = workers
    await add_jobs(postgres[0], JobStatus.PROCESSING, worker_id=first.worker_id)
    await drop_lock_connection(first, postgres[1])

    await first._check()

    assert await second._check() == 0
