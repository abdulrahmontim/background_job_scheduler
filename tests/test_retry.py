import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from app.config import Settings
from app.models.job import Job, JobStatus
from app.scheduler.heap import MinHeap
from app.worker import starvation, worker


async def always_fails(job_id, payload):
    raise ConnectionError("boom")


@pytest.mark.asyncio
@pytest.mark.parametrize("max_retries, expected", [(1, JobStatus.FAILED), (2, JobStatus.PENDING)])
async def test_max_retries_decides_when_a_job_is_dead(monkeypatch, db_session, max_retries, expected):
    monkeypatch.setattr(worker, "settings", Settings(MAX_RETRIES=max_retries))
    monkeypatch.setattr(worker, "process_email_job", always_fails)
    job = Job(id=uuid.uuid4(), type="email", payload={}, scheduled_at=datetime.now(timezone.utc))
    db_session.add(job)
    await db_session.commit()

    await worker.WorkerEngine(MinHeap())._process_job(job.id)

    await db_session.refresh(job)
    assert job.status == expected


@pytest.mark.asyncio
async def test_starvation_threshold_comes_from_settings(monkeypatch, db_session):
    settings = Settings(STARVATION_THRESHOLD_SECONDS=60, STARVATION_CHECK_INTERVAL_SECONDS=7)
    monkeypatch.setattr(starvation, "get_settings", lambda: settings, raising=False)
    waits = []

    async def one_round_only(seconds):
        waits.append(seconds)
        if len(waits) > 1:
            raise asyncio.CancelledError

    monkeypatch.setattr(starvation.asyncio, "sleep", one_round_only)
    waited = datetime.now(timezone.utc) - timedelta(minutes=5)
    job = Job(id=uuid.uuid4(), type="email", payload={}, scheduled_at=waited, effective_priority=3)
    db_session.add(job)
    await db_session.commit()

    with pytest.raises(asyncio.CancelledError):
        await starvation.starvation_daemon()

    await db_session.refresh(job)
    assert job.effective_priority == 2
    assert waits == [7, 7]
