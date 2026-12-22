import uuid
from datetime import datetime, timezone

import pytest
from sqlalchemy import select

from app.models.dlq import DeadLetterJob
from app.models.job import Job, JobStatus
from app.scheduler.heap import MinHeap
from app.worker.worker import WorkerEngine


@pytest.mark.asyncio
async def test_job_nobody_can_run_fails_and_reaches_the_dlq(db_session):
    job = Job(id=uuid.uuid4(), type="sms", payload={}, scheduled_at=datetime.now(timezone.utc))
    db_session.add(job)
    await db_session.commit()

    worker = WorkerEngine(MinHeap())
    for _ in range(worker.max_retries):
        await worker._process_job(job.id)

    await db_session.refresh(job)
    entry = await db_session.scalar(select(DeadLetterJob))
    assert job.status == JobStatus.FAILED
    assert entry.error_message == "Unknown job type: sms"
