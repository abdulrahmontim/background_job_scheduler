import json
import uuid
from datetime import datetime, timezone

import pytest

from app.dag.resolver import dependencies_are_met, parse_dependencies
from app.models.job import Job, JobStatus
from app.scheduler.heap import MinHeap
from app.scheduler.manager import JobPoller


@pytest.mark.asyncio
async def test_dag_dependency_resolver(db_session):
    """
    Phase 5.2: Ensure jobs are blocked if parents are not COMPLETED.
    """
    now = datetime.now(timezone.utc)
    
    id_parent_done = uuid.uuid4()
    id_parent_pending = uuid.uuid4()
    id_child_blocked = uuid.uuid4()
    id_child_ready = uuid.uuid4()

    # 1. SETUP: Create the DAG
    parent_done = Job(id=id_parent_done, type="test", status=JobStatus.COMPLETED, scheduled_at=now, payload={}, dependencies=[])
    parent_pending = Job(id=id_parent_pending, type="test", status=JobStatus.PENDING, scheduled_at=now, payload={}, dependencies=[])
    
    # Child Blocked depends on the PENDING parent
    child_blocked = Job(
        id=id_child_blocked, type="test", status=JobStatus.PENDING, 
        scheduled_at=now, payload={}, 
        dependencies=json.dumps([str(id_parent_pending)]) 
    )
    
    # Child Ready depends on the COMPLETED parent
    child_ready = Job(
        id=id_child_ready, type="test", status=JobStatus.PENDING, 
        scheduled_at=now, payload={}, 
        dependencies=json.dumps([str(id_parent_done)])
    )

    db_session.add_all([parent_done, parent_pending, child_blocked, child_ready])
    await db_session.commit()

    # 2. ACT: Check readiness
    is_blocked_ready = await dependencies_are_met(db_session, child_blocked)
    is_child_ready = await dependencies_are_met(db_session, child_ready)
    is_parent_ready = await dependencies_are_met(db_session, parent_pending)

    # 3. ASSERT: Validate the Gatekeeper logic
    assert is_blocked_ready is False, "Child with pending parent should NOT be ready"
    assert is_child_ready is True, "Child with completed parent SHOULD be ready"
    assert is_parent_ready is True, "Job with no dependencies SHOULD be ready"


@pytest.mark.parametrize("raw", [None, [], "", "[]", "not json", ["not-a-uuid"]])
def test_unusable_dependencies_count_as_none(raw):
    assert parse_dependencies(raw) == []


@pytest.mark.asyncio
async def test_poller_leaves_blocked_jobs_pending(db_session):
    now = datetime.now(timezone.utc)
    parent = Job(id=uuid.uuid4(), type="test", scheduled_at=now, payload={}, status=JobStatus.PROCESSING)
    child = Job(id=uuid.uuid4(), type="test", scheduled_at=now, payload={}, dependencies=[str(parent.id)])
    db_session.add_all([parent, child])
    await db_session.commit()

    heap = MinHeap()
    await JobPoller(heap)._fetch_and_load_jobs()

    await db_session.refresh(child)
    assert heap.is_empty()
    assert child.status == JobStatus.PENDING
