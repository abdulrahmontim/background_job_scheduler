import uuid
from datetime import datetime, timedelta, timezone

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient
from sqlalchemy import func, select

from app.main import app
from app.models.dlq import DeadLetterJob
from app.models.job import Job, JobStatus
from app.scheduler.dlq_manager import replay_all_dlq_jobs

LAST_WEEK = datetime.now(timezone.utc) - timedelta(days=7)


@pytest_asyncio.fixture
async def client():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        yield client


@pytest_asyncio.fixture
async def dead_job(db_session):
    """A priority 1 job that failed for good, with its DLQ entry."""
    job = Job(
        id=uuid.uuid4(), type="email", payload={"email": "a@example.com"},
        status=JobStatus.FAILED, priority=1, effective_priority=1,
        retry_count=3, error_message="boom", scheduled_at=LAST_WEEK,
    )
    entry = DeadLetterJob(
        id=uuid.uuid4(), original_job_id=job.id, type=job.type,
        payload=job.payload, error_message="boom",
    )
    db_session.add_all([job, entry])
    await db_session.commit()
    return job, entry


async def retry_through_api(client, entry):
    response = await client.post(f"/api/dlq/{entry.id}/retry")
    assert response.status_code == 200


async def retry_through_script(client, entry):
    await replay_all_dlq_jobs()


@pytest.mark.asyncio
@pytest.mark.parametrize("retry", [retry_through_api, retry_through_script])
async def test_both_ways_to_retry_reset_the_original_job(client, db_session, dead_job, retry):
    job, entry = dead_job

    await retry(client, entry)

    await db_session.refresh(job)
    assert job.status == JobStatus.PENDING
    assert job.priority == 1
    assert job.retry_count == 0
    assert await db_session.scalar(select(func.count(Job.id))) == 1
    assert await db_session.scalar(select(func.count(DeadLetterJob.id))) == 0


@pytest.mark.asyncio
async def test_retry_rebuilds_a_deleted_job_under_the_same_id(client, db_session, dead_job):
    job, entry = dead_job
    job_id = job.id
    await db_session.delete(job)
    await db_session.commit()

    await retry_through_api(client, entry)

    rebuilt = await db_session.get(Job, job_id)
    assert rebuilt.status == JobStatus.PENDING
    assert rebuilt.payload == {"email": "a@example.com"}


@pytest.mark.asyncio
async def test_retrying_an_unknown_entry_is_404(client):
    response = await client.post(f"/api/dlq/{uuid.uuid4()}/retry")
    assert response.status_code == 404
