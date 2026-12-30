import os
import uuid
from datetime import datetime, timedelta, timezone

import pytest
import pytest_asyncio
from sqlalchemy import event, select
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from app.database import AsyncSessionLocal, Base
from app.models.job import Job, JobStatus
from app.scheduler import manager
from app.scheduler.heap import MinHeap
from app.scheduler.manager import JobPoller

POSTGRES_URL = os.getenv("TEST_POSTGRES_URL")
NOW = datetime.now(timezone.utc)


def make_job(name: str, effective_priority: int, **values) -> Job:
    return Job(id=uuid.uuid4(), type=name, payload={}, scheduled_at=NOW, effective_priority=effective_priority, **values)


async def pending(session) -> set:
    return set(await session.scalars(select(Job.type).where(Job.status == JobStatus.PENDING)))


@pytest.mark.asyncio
async def test_backlog_waits_in_the_database_and_urgent_jobs_go_first(monkeypatch, db_session):
    monkeypatch.setattr(manager, "MAX_JOBS_IN_HEAP", 2, raising=False)
    db_session.add_all([make_job("low", 3), make_job("medium", 2), make_job("high", 1)])
    await db_session.commit()
    heap = MinHeap()
    poller = JobPoller(heap)

    await poller._fetch_and_load_jobs()
    assert await pending(db_session) == {"low"}

    await poller._fetch_and_load_jobs()
    assert len(heap) == 2, "a full heap takes no more jobs"

    heap.pop()
    await poller._fetch_and_load_jobs()
    assert await pending(db_session) == set()


@pytest.mark.asyncio
async def test_blocked_jobs_do_not_use_up_places(monkeypatch, db_session):
    monkeypatch.setattr(manager, "MAX_JOBS_IN_HEAP", 1, raising=False)
    parent = make_job("parent", 3)
    parent.scheduled_at = NOW + timedelta(hours=1)
    db_session.add_all([parent, make_job("blocked", 1, dependencies=[str(parent.id)]), make_job("ready", 3)])
    await db_session.commit()

    await JobPoller(MinHeap())._fetch_and_load_jobs()

    assert await pending(db_session) == {"parent", "blocked"}


@pytest_asyncio.fixture(params=["sqlite", "postgres"])
async def sessions(request, monkeypatch):
    if request.param == "sqlite":
        yield AsyncSessionLocal
        return
    if not POSTGRES_URL:
        pytest.skip("TEST_POSTGRES_URL is not set")
    engine = create_async_engine(POSTGRES_URL)
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
        await conn.run_sync(Base.metadata.create_all)
    factory = async_sessionmaker(engine, expire_on_commit=False)
    monkeypatch.setattr(manager, "AsyncSessionLocal", factory)
    yield factory
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    await engine.dispose()


@pytest.fixture
def jobs_read():
    """The type of every job that is read from the database."""
    names = []

    def on_load(job, context):
        names.append(job.type)

    event.listen(Job, "load", on_load)
    yield names
    event.remove(Job, "load", on_load)


@pytest.mark.asyncio
async def test_big_backlog_is_not_loaded_as_a_whole(monkeypatch, sessions, jobs_read):
    monkeypatch.setattr(manager, "MAX_JOBS_IN_HEAP", 5)
    monkeypatch.setattr(manager, "PAGE_SIZE", 5, raising=False)
    async with sessions() as session:
        session.add_all(make_job("backlog", 3) for _ in range(50))
        await session.commit()
    heap = MinHeap()

    await JobPoller(heap)._fetch_and_load_jobs()

    assert len(heap) == 5
    assert len(jobs_read) == 5


@pytest.mark.asyncio
async def test_ready_jobs_are_found_behind_pages_of_blocked_ones(monkeypatch, sessions, jobs_read):
    monkeypatch.setattr(manager, "MAX_JOBS_IN_HEAP", 3)
    monkeypatch.setattr(manager, "PAGE_SIZE", 2, raising=False)
    parent = make_job("parent", 1)
    parent.scheduled_at = NOW + timedelta(hours=1)
    # The same priority and time, so only the ID puts them in order.
    blocked = [make_job("blocked", 1, dependencies=[str(parent.id)]) for _ in range(7)]
    async with sessions() as session:
        session.add_all([parent, *blocked, make_job("ready", 2), make_job("ready", 3)])
        await session.commit()
    heap = MinHeap()

    await JobPoller(heap)._fetch_and_load_jobs()

    assert len(heap) == 2
    assert sorted(jobs_read) == ["blocked"] * 7 + ["ready"] * 2, "every due job is read exactly once"
    async with sessions() as session:
        assert await pending(session) == {"parent", "blocked"}
