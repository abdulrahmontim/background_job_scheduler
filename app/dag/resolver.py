import json
from uuid import UUID

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.models.job import Job, JobStatus


def parse_dependencies(raw: list | str | None) -> list[UUID]:
    """Turn the stored value into UUIDs. Values that are not UUIDs are ignored."""
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except json.JSONDecodeError:
            return []

    parsed = []
    for value in raw or []:
        try:
            parsed.append(UUID(str(value)))
        except ValueError:
            continue
    return parsed


async def dependencies_are_met(session: AsyncSession, job: Job) -> bool:
    """True only if every parent job is COMPLETED."""
    parent_ids = parse_dependencies(job.dependencies)
    if not parent_ids:
        return True

    blocking_parent = await session.scalar(
        select(Job.id)
        .where(Job.id.in_(parent_ids), Job.status != JobStatus.COMPLETED)
        .limit(1)
    )
    return blocking_parent is None
