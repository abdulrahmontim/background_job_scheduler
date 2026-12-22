from uuid import UUID

import structlog
from sqlalchemy import String, cast, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.job import Job, JobStatus

logger = structlog.get_logger(__name__)

# Also how we recognise jobs that were cancelled here, and not by a person.
PARENT_DIED = "Cancelled automatically: a job it depends on failed or was cancelled."
DEAD = (JobStatus.FAILED, JobStatus.CANCELLED)


async def update_dependents(session: AsyncSession) -> None:
    """Keep waiting jobs in step with the jobs they depend on.

    A job whose parent failed or was cancelled could wait forever, so it is
    cancelled too. If that parent is retried later, the job goes back to PENDING.
    """
    # Each round can affect the next one: a cancelled job may be a parent itself.
    while await _cancel_blocked(session) or await _revive_unblocked(session):
        pass


async def _cancel_blocked(session: AsyncSession) -> int:
    waiting = await _jobs_with_parents(session, Job.status == JobStatus.PENDING)
    dead = await _dead_parents(session, waiting)
    blocked = [job_id for job_id, parents in waiting.items() if parents & dead]
    return await _move(session, blocked, JobStatus.PENDING, JobStatus.CANCELLED, PARENT_DIED)


async def _revive_unblocked(session: AsyncSession) -> int:
    cancelled = await _jobs_with_parents(
        session, Job.status == JobStatus.CANCELLED, Job.error_message == PARENT_DIED
    )
    dead = await _dead_parents(session, cancelled)
    unblocked = [job_id for job_id, parents in cancelled.items() if not parents & dead]
    return await _move(session, unblocked, JobStatus.CANCELLED, JobStatus.PENDING, None)


async def _jobs_with_parents(session: AsyncSession, *conditions) -> dict[UUID, set[UUID]]:
    rows = await session.execute(
        select(Job.id, Job.dependencies).where(*conditions, cast(Job.dependencies, String) != "[]")
    )
    return {job_id: _to_uuids(dependencies) for job_id, dependencies in rows}


def _to_uuids(dependencies) -> set[UUID]:
    # Old rows can contain values that are not UUIDs. They never block a job.
    parents = set()
    for value in dependencies if isinstance(dependencies, list) else []:
        try:
            parents.add(UUID(str(value)))
        except ValueError:
            continue
    return parents


async def _dead_parents(session: AsyncSession, jobs: dict[UUID, set[UUID]]) -> set[UUID]:
    parents = set().union(*jobs.values())
    if not parents:
        return set()
    return set(await session.scalars(select(Job.id).where(Job.id.in_(parents), Job.status.in_(DEAD))))


async def _move(session, job_ids, old: JobStatus, new: JobStatus, message: str | None) -> int:
    if not job_ids:
        return 0
    # Checking the old status again protects a job that changed in the meantime.
    result = await session.execute(
        update(Job)
        .where(Job.id.in_(job_ids), Job.status == old)
        .values(status=new, error_message=message)
        .execution_options(synchronize_session=False)
    )
    await session.commit()
    logger.info(f"Moved {result.rowcount} dependent jobs from {old.name} to {new.name}")
    return result.rowcount
