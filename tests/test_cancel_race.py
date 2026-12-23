import asyncio
import os
import uuid
from datetime import datetime, timezone

import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.database import Base
from app.models.job import Job, JobStatus
from app.repositories.job_repository import JobQuery
from app.scheduler.heap import MinHeap
from app.services.job_service import JobService
from app.worker import worker

POSTGRES_URL = os.getenv("TEST_POSTGRES_URL")
pytestmark = pytest.mark.skipif(not POSTGRES_URL, reason="row locks need TEST_POSTGRES_URL")


@pytest_asyncio.fixture
async def sessions():
    engine = create_async_engine(POSTGRES_URL)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)
    yield async_sessionmaker(engine, expire_on_commit=False)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await engine.dispose()


@pytest.mark.asyncio
async def test_cancel_does_not_overwrite_a_job_that_just_completed(monkeypatch, sessions):
    running, may_finish = asyncio.Event(), asyncio.Event()

    async def slow_job(job_id, payload):
        running.set()
        await may_finish.wait()

    monkeypatch.setattr(worker, "AsyncSessionLocal", sessions)
    monkeypatch.setattr(worker, "process_email_job", slow_job)
    job_id = uuid.uuid4()
    async with sessions() as session:
        session.add(Job(id=job_id, type="email", payload={}, status=JobStatus.PROCESSING, scheduled_at=datetime.now(timezone.utc)))
        await session.commit()

    async def cancel():
        async with sessions() as session:
            await JobService(JobQuery(session)).cancel_job(job_id)

    work = asyncio.create_task(worker.WorkerEngine(MinHeap())._process_job(job_id))
    await running.wait()
    cancelling = asyncio.create_task(cancel())
    await asyncio.sleep(0.2)
    may_finish.set()
    await work

    with pytest.raises(ValueError, match="completed"):
        await cancelling
    async with sessions() as session:
        assert (await session.get(Job, job_id)).status == JobStatus.COMPLETED
