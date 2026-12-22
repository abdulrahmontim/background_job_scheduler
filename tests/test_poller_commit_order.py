import uuid
from datetime import datetime, timezone

import pytest
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.job import Job
from app.scheduler.heap import MinHeap
from app.scheduler.manager import JobPoller


@pytest.mark.asyncio
async def test_jobs_enter_the_heap_only_after_the_commit(monkeypatch, db_session):
    now = datetime.now(timezone.utc)
    db_session.add_all(Job(id=uuid.uuid4(), type="test", payload={}, scheduled_at=now) for _ in range(2))
    await db_session.commit()

    events = []
    real_commit = AsyncSession.commit

    async def commit(session):
        await real_commit(session)
        events.append("commit")

    class RecordingHeap(MinHeap):
        def push(self, node):
            events.append("push")
            super().push(node)

    monkeypatch.setattr(AsyncSession, "commit", commit)
    await JobPoller(RecordingHeap())._fetch_and_load_jobs()

    assert events == ["commit", "push", "push"]
