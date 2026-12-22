import asyncio
import uuid
from datetime import datetime, timezone

import pytest

from app.models.job import Job, JobStatus
from app.scheduler.dependents import update_dependents
from app.scheduler.heap import MinHeap
from app.scheduler.manager import JobPoller

PENDING, CANCELLED, FAILED = JobStatus.PENDING, JobStatus.CANCELLED, JobStatus.FAILED


def make_job(status=PENDING, parents=(), **values) -> Job:
    return Job(
        id=uuid.uuid4(), type="test", payload={}, status=status, scheduled_at=datetime.now(timezone.utc),
        dependencies=[str(parent.id) for parent in parents], **values,
    )


async def save(session, *jobs):
    session.add_all(jobs)
    await session.commit()


async def statuses(session, *jobs) -> list:
    for job in jobs:
        await session.refresh(job)
    return [job.status for job in jobs]


@pytest.mark.asyncio
@pytest.mark.parametrize("dead", [FAILED, CANCELLED])
async def test_whole_chain_below_a_dead_job_is_cancelled(db_session, dead):
    parent = make_job(dead)
    child = make_job(parents=[parent])
    grandchild = make_job(parents=[child])
    await save(db_session, parent, child, grandchild)

    await update_dependents(db_session)

    assert await statuses(db_session, child, grandchild) == [CANCELLED, CANCELLED]
    assert "depends on" in child.error_message


@pytest.mark.asyncio
@pytest.mark.parametrize("alive", [PENDING, JobStatus.PROCESSING, JobStatus.COMPLETED])
async def test_jobs_with_living_parents_are_left_alone(db_session, alive):
    parent = make_job(alive)
    child, unrelated = make_job(parents=[parent]), make_job()
    await save(db_session, parent, child, unrelated)

    await update_dependents(db_session)

    assert await statuses(db_session, child, unrelated) == [PENDING, PENDING]


@pytest.mark.asyncio
async def test_retrying_the_parent_brings_the_chain_back(db_session):
    parent = make_job(FAILED)
    child = make_job(parents=[parent])
    grandchild = make_job(parents=[child])
    await save(db_session, parent, child, grandchild)
    await update_dependents(db_session)

    parent.status = PENDING
    await db_session.commit()
    await update_dependents(db_session)

    assert await statuses(db_session, child, grandchild) == [PENDING, PENDING]
    assert child.error_message is None


@pytest.mark.asyncio
async def test_job_stays_cancelled_while_another_parent_is_dead(db_session):
    first, second = make_job(FAILED), make_job(FAILED)
    child = make_job(parents=[first, second])
    await save(db_session, first, second, child)
    await update_dependents(db_session)

    first.status = JobStatus.COMPLETED
    await db_session.commit()
    await update_dependents(db_session)

    assert await statuses(db_session, child) == [CANCELLED]


@pytest.mark.asyncio
async def test_job_cancelled_by_a_person_is_never_brought_back(db_session):
    parent = make_job(JobStatus.COMPLETED)
    child = make_job(CANCELLED, parents=[parent])
    await save(db_session, parent, child)

    await update_dependents(db_session)

    assert await statuses(db_session, child) == [CANCELLED]


@pytest.mark.asyncio
async def test_poller_does_this_by_itself(db_session):
    parent = make_job(FAILED)
    child = make_job(parents=[parent])
    await save(db_session, parent, child)

    poller = asyncio.create_task(JobPoller(MinHeap()).start())
    await asyncio.sleep(0.2)  # the first round is done, and the poller is waiting
    poller.cancel()

    assert await statuses(db_session, child) == [CANCELLED]
