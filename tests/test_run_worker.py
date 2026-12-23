import pytest
from sqlalchemy import func, select

import run_worker
from app.models.job import Job


class IdleLoop:
    """Replaces the poller and the worker, whose loops never end."""

    def __init__(self, *args, **kwargs):
        pass

    async def start(self):
        pass


@pytest.mark.asyncio
async def test_starting_the_worker_does_not_create_jobs(monkeypatch, db_session):
    monkeypatch.setattr(run_worker, "JobPoller", IdleLoop)
    monkeypatch.setattr(run_worker, "WorkerEngine", IdleLoop)

    await run_worker.main()

    assert await db_session.scalar(select(func.count(Job.id))) == 0
