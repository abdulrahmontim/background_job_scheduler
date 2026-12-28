from datetime import datetime, timezone
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.dlq import DeadLetterJob
from app.models.job import Job, JobStatus


class DLQService:
    """The one place that knows how to bring a dead job back."""

    def __init__(self, db: AsyncSession):
        self.db = db

    async def list_entries(self) -> list[DeadLetterJob]:
        result = await self.db.execute(
            select(DeadLetterJob).order_by(DeadLetterJob.failed_at.desc())
        )
        return list(result.scalars().all())

    async def retry(self, dlq_id: UUID) -> Job | None:
        """Retry one entry. Returns None if it does not exist."""
        entry = await self.db.scalar(
            select(DeadLetterJob).where(DeadLetterJob.id == dlq_id).with_for_update()
        )
        if not entry:
            return None

        job = await self._resurrect(entry)
        await self.db.commit()
        return job

    async def retry_all(self) -> list[Job]:
        """Retry every entry, all in one transaction."""
        entries = await self.db.scalars(select(DeadLetterJob).with_for_update())
        jobs = [await self._resurrect(entry) for entry in entries.all()]
        await self.db.commit()
        return jobs

    async def _resurrect(self, entry: DeadLetterJob) -> Job:
        """Reset the original job, keeping its ID.

        Other jobs may depend on that ID, and they stay blocked until the job
        with that exact ID is COMPLETED.
        """
        job = await self.db.get(Job, entry.original_job_id, with_for_update=True)
        if job is None:
            # The original row was deleted, so rebuild it under the same ID.
            job = Job(id=entry.original_job_id, type=entry.type, payload=entry.payload)
            self.db.add(job)

        job.status = JobStatus.PENDING
        job.retry_count = 0
        job.error_message = None
        job.scheduled_at = datetime.now(timezone.utc)

        await self.db.delete(entry)
        return job
