import pytest
import pytest_asyncio
from httpx import ASGITransport, AsyncClient

from app import auth
from app.config import get_settings
from app.main import app

real_is_allowed = auth.is_allowed


@pytest.fixture(autouse=True)
def check_the_password(logged_in, monkeypatch):
    monkeypatch.setattr(auth, "is_allowed", real_is_allowed)


@pytest_asyncio.fixture
async def client():
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://test") as client:
        yield client


@pytest.mark.asyncio
@pytest.mark.parametrize("path", ["/", "/main.js", "/api/jobs", "/api/dlq", "/api/sse/stream", "/docs", "/openapi.json"])
async def test_everything_needs_the_password(client, path):
    response = await client.get(path)
    assert response.status_code == 401
    assert response.headers["www-authenticate"].startswith("Basic")


@pytest.mark.asyncio
@pytest.mark.parametrize("login", [("admin", "wrong"), ("admin", ""), ("root", "test-password")])
async def test_wrong_login_is_refused(client, login):
    assert (await client.get("/api/jobs", auth=login)).status_code == 401


@pytest.mark.asyncio
@pytest.mark.parametrize("header", ["", "Basic", "Basic %%%", "Basic YWRtaW4=", "Bearer test-password"])
async def test_broken_headers_are_refused(client, header):
    assert (await client.get("/api/jobs", headers={"Authorization": header})).status_code == 401


@pytest.mark.asyncio
async def test_right_login_works(client):
    login = ("admin", "test-password")
    assert (await client.get("/", auth=login)).status_code == 200
    assert (await client.get("/api/jobs", auth=login)).status_code == 200


@pytest.mark.asyncio
async def test_missing_password_setting_does_not_open_the_dashboard(client, monkeypatch):
    monkeypatch.setattr(get_settings(), "DASHBOARD_PASSWORD", "")
    assert (await client.get("/api/jobs", auth=("admin", ""))).status_code == 503


@pytest.mark.asyncio
async def test_other_sites_get_no_cors_access(client):
    response = await client.options("/api/jobs", headers={
        "Origin": "https://evil.example", "Access-Control-Request-Method": "POST",
        "Access-Control-Request-Headers": "content-type",
    })
    assert "access-control-allow-origin" not in response.headers
