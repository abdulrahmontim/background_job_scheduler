from datetime import datetime, timedelta, timezone

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from app.main import app
from app.scheduler.heap import MinHeap
from app.scheduler.manager import JobPoller


@pytest_asyncio.fixture
async def client():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        yield client


def job_body(priority: int) -> dict:
    due = datetime.now(timezone.utc) - timedelta(minutes=1)
    return {"type": "email", "payload": {}, "priority": priority, "scheduled_at": due.isoformat()}


@pytest.mark.asyncio
@pytest.mark.parametrize("priority", [1, 2, 3])
async def test_new_job_starts_at_its_own_priority(client, priority):
    response = await client.post("/api/jobs", json=job_body(priority))

    assert response.status_code == 201
    assert response.json()["effective_priority"] == priority


@pytest.mark.asyncio
async def test_urgent_job_runs_before_older_low_priority_job(client):
    await client.post("/api/jobs", json=job_body(3))
    urgent = (await client.post("/api/jobs", json=job_body(1))).json()

    heap = MinHeap()
    await JobPoller(heap)._fetch_and_load_jobs()

    assert str(heap.pop().job_id) == urgent["id"]
