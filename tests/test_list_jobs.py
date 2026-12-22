import uuid
from datetime import datetime, timedelta, timezone

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from app.main import app
from app.models.job import Job, JobStatus

NOW = datetime.now(timezone.utc)


@pytest_asyncio.fixture
async def client():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        yield client


@pytest_asyncio.fixture(autouse=True)
async def sixty_jobs(db_session):
    db_session.add_all(
        Job(
            id=uuid.uuid4(), type=f"job-{i}", payload={}, scheduled_at=NOW,
            created_at=NOW - timedelta(minutes=i),
            status=JobStatus.FAILED if i == 59 else JobStatus.PENDING,
        )
        for i in range(60)
    )
    await db_session.commit()


@pytest.mark.asyncio
async def test_every_job_can_be_reached(client):
    first = (await client.get("/api/jobs")).json()
    second = (await client.get("/api/jobs", params={"offset": 50})).json()

    assert [job["type"] for job in first + second] == [f"job-{i}" for i in range(60)]


@pytest.mark.asyncio
async def test_filter_by_status(client):
    jobs = (await client.get("/api/jobs", params={"status": "failed"})).json()
    assert [job["type"] for job in jobs] == ["job-59"]


@pytest.mark.asyncio
@pytest.mark.parametrize("params", [{"limit": 0}, {"limit": 201}, {"offset": -1}, {"status": "nope"}])
async def test_bad_params_are_rejected(client, params):
    assert (await client.get("/api/jobs", params=params)).status_code == 422
