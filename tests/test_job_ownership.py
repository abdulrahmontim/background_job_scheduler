import uuid
from datetime import datetime, timezone

import pytest

from app.models.job import Job, JobStatus
from app.scheduler.heap import MinHeap
from app.scheduler.manager import JobPoller
from app.worker import worker


@pytest.fixture
def emails(monkeypatch):
    """The IDs of the jobs that were really run."""
    sent = []

    async def send(job_id, payload):
        sent.append(job_id)
        if payload.get("fail"):
            raise ConnectionError("boom")

    monkeypatch.setattr(worker, "process_email_job", send)
    return sent


async def add_job(session, **values) -> Job:
    job = Job(id=uuid.uuid4(), type="email", scheduled_at=datetime.now(timezone.utc), **{"payload": {}, **values})
    session.add(job)
    await session.commit()
    return job


@pytest.mark.asyncio
@pytest.mark.parametrize("payload, expected", [({}, JobStatus.COMPLETED), ({"fail": True}, JobStatus.PENDING)])
async def test_job_belongs_to_the_worker_from_claim_to_end(db_session, emails, payload, expected):
    job = await add_job(db_session, payload=payload)

    await JobPoller(MinHeap(), worker_id=1)._fetch_and_load_jobs()
    await db_session.refresh(job)
    assert (job.status, job.worker_id) == (JobStatus.PROCESSING, 1)

    await worker.WorkerEngine(MinHeap(), worker_id=1)._process_job(job.id)
    await db_session.refresh(job)
    assert emails == [job.id]
    assert (job.status, job.worker_id) == (expected, None)


@pytest.mark.asyncio
@pytest.mark.parametrize("status, owner", [(JobStatus.PENDING, None), (JobStatus.PROCESSING, 2)])
async def test_worker_skips_a_job_it_no_longer_owns(db_session, emails, status, owner):
    job = await add_job(db_session, status=status, worker_id=owner)

    await worker.WorkerEngine(MinHeap(), worker_id=1)._process_job(job.id)

    await db_session.refresh(job)
    assert emails == []
    assert (job.status, job.worker_id) == (status, owner)
