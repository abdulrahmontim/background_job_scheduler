import asyncio
import uuid
from datetime import datetime, timedelta, timezone

import pytest

from app.scheduler.heap import JobNode, MinHeap
from app.worker.worker import WorkerEngine

NOW = datetime.now(timezone.utc)


def heap_of(count: int) -> MinHeap:
    heap = MinHeap()
    for i in range(count):
        heap.push(JobNode(uuid.uuid4(), effective_priority=1, scheduled_at=NOW + timedelta(seconds=i)))
    return heap


class Recorder:
    """Stands in for _process_job and records how many jobs overlap."""

    def __init__(self, fail: bool = False):
        self.running = 0
        self.most_at_once = 0
        self.finished = 0
        self.fail = fail

    async def __call__(self, job_id):
        self.running += 1
        self.most_at_once = max(self.most_at_once, self.running)
        await asyncio.sleep(0.05)
        self.running -= 1
        if self.fail:
            raise RuntimeError("boom")
        self.finished += 1


def make_worker(monkeypatch, jobs: int, limit: int, recorder: Recorder) -> WorkerEngine:
    worker = WorkerEngine(heap_of(jobs))
    worker.semaphore = asyncio.Semaphore(limit)
    monkeypatch.setattr(worker, "_process_job", recorder)
    return worker


@pytest.mark.asyncio
async def test_jobs_run_at_the_same_time_up_to_the_limit(monkeypatch):
    recorder = Recorder()
    worker = make_worker(monkeypatch, jobs=7, limit=3, recorder=recorder)

    task = asyncio.create_task(worker.start())
    await asyncio.sleep(0.4)
    task.cancel()
    await task

    assert recorder.most_at_once == 3
    assert recorder.finished == 7


@pytest.mark.asyncio
async def test_shutdown_waits_for_running_jobs(monkeypatch):
    recorder = Recorder()
    worker = make_worker(monkeypatch, jobs=2, limit=2, recorder=recorder)

    task = asyncio.create_task(worker.start())
    await asyncio.sleep(0.02)
    assert recorder.running == 2
    task.cancel()
    await task

    assert recorder.finished == 2


@pytest.mark.asyncio
async def test_a_crashing_job_gives_its_slot_back(monkeypatch):
    recorder = Recorder(fail=True)
    worker = make_worker(monkeypatch, jobs=4, limit=1, recorder=recorder)

    task = asyncio.create_task(worker.start())
    await asyncio.sleep(0.4)
    task.cancel()
    await task

    assert worker.heap.is_empty()
    assert not worker.semaphore.locked()
