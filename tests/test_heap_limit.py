import uuid
from datetime import datetime, timedelta, timezone

import pytest
from sqlalchemy import select

from app.models.job import Job, JobStatus
from app.scheduler import manager
from app.scheduler.heap import MinHeap
from app.scheduler.manager import JobPoller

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
