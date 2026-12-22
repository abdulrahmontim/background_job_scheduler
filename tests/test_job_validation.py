import uuid

import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from app.main import app

VALID = {"type": "email", "payload": {}, "scheduled_at": "2026-01-01T00:00:00Z"}


@pytest_asyncio.fixture
async def client():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        yield client


@pytest.mark.asyncio
@pytest.mark.parametrize("bad", [
    {"type": ""},
    {"type": "x" * 51},
    {"interval": 0},
    {"interval": -5},
    {"interval": 2**31},
    {"dependencies": ["not-a-uuid"]},
    {"dependencies": [str(uuid.uuid4())]},
])
async def test_bad_input_is_rejected(client, bad):
    response = await client.post("/api/jobs", json=VALID | bad)
    assert response.status_code == 422


@pytest.mark.asyncio
async def test_existing_dependency_is_accepted(client):
    parent = (await client.post("/api/jobs", json=VALID)).json()["id"]

    response = await client.post("/api/jobs", json=VALID | {"dependencies": [parent.upper()], "interval": 60})

    assert response.status_code == 201
    assert response.json()["dependencies"] == [parent]
