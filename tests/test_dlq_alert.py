import uuid
from datetime import datetime, timezone

import pytest

from app.models.job import Job
from app.scheduler.heap import MinHeap
from app.worker import worker


async def always_fails(job_id, payload):
    raise ConnectionError("boom")


@pytest.mark.asyncio
async def test_alert_fires_when_the_threshold_is_reached(monkeypatch, db_session):
    warnings = []
    monkeypatch.setattr(worker, "process_email_job", always_fails)
    monkeypatch.setattr(worker.logger, "warning", warnings.append, raising=False)
    monkeypatch.setattr(worker.settings, "DLQ_ALERT_THRESHOLD", 1)
    job = Job(id=uuid.uuid4(), type="email", payload={}, retry_count=2, scheduled_at=datetime.now(timezone.utc))
    db_session.add(job)
    await db_session.commit()

    await worker.WorkerEngine(MinHeap())._process_job(job.id)

    assert any("DLQ threshold reached: 1 items" in message for message in warnings)
