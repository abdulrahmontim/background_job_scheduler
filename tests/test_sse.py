import pytest

from app.api import sse


@pytest.mark.asyncio
async def test_error_details_are_not_sent_to_the_browser(monkeypatch):
    async def broken():
        raise RuntimeError("connection to db.internal:5432 refused")

    monkeypatch.setattr(sse, "fetch_job_metrics", broken)
    stream = sse.metric_generator()

    message = await anext(stream)
    await stream.aclose()

    assert "db.internal" not in message
    assert '"error"' in message
