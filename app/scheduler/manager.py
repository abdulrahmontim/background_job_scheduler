import asyncio
import structlog
from datetime import datetime, timezone
from sqlalchemy import select

from app.dag.resolver import dependencies_are_met
from app.database import AsyncSessionLocal
from app.models.job import Job, JobStatus
from app.scheduler.dependents import update_dependents
from app.scheduler.heap import MinHeap, JobNode

logger = structlog.get_logger(__name__)

# Jobs beyond this wait in the database, where the starvation daemon can still
# raise their priority. Once a job is in the heap its place is fixed.
MAX_JOBS_IN_HEAP = 100


class JobPoller:
    def __init__(self, heap: MinHeap, poll_interval: float = 5, worker_id: int | None = None):
        self.heap = heap
        self.worker_id = worker_id
        self.poll_interval = poll_interval
        self.is_running = False
        
    async def start(self):
        self.is_running = True
        while self.is_running:
            try:
                async with AsyncSessionLocal() as session:
                    await update_dependents(session)
                await self._fetch_and_load_jobs()
            except Exception as e:
                logger.error(f"Error fetching jobs: {e}")
            await asyncio.sleep(self.poll_interval)
        
    async def stop(self):
        self.is_running = False
        logger.info("Job Poller Engine stopped")
        
    async def _fetch_and_load_jobs(self):
        free_places = MAX_JOBS_IN_HEAP - len(self.heap)
        if free_places <= 0:
            return

        async with AsyncSessionLocal() as session:
            nodes = []
            now = datetime.now(timezone.utc)

            query = select(Job).where(
                Job.status == JobStatus.PENDING,
                Job.scheduled_at <= now
            ).order_by(
                Job.effective_priority, Job.scheduled_at
            ).with_for_update(skip_locked=True)
            
            result = await session.execute(query)
            jobs = result.scalars().all()
            
            if not jobs:
                return
            
            loaded_count = 0
            for job in jobs:
                if loaded_count >= free_places:
                    break
                # PHASE 5.2: DAG Gatekeeper check
                if not await dependencies_are_met(session, job):
                    continue  # Skip this job, let it stay PENDING

                job.status = JobStatus.PROCESSING
                job.worker_id = self.worker_id
                
                node = JobNode(
                    job_id=job.id,
                    effective_priority=job.effective_priority,
                    scheduled_at=job.scheduled_at,
                    created_at=job.created_at
                )
                nodes.append(node)
                loaded_count += 1
                
            await session.commit()

            # Push only after the commit. Until then these rows are locked, and
            # a worker that popped one would skip it and lose it for good.
            for node in nodes:
                self.heap.push(node)
            if loaded_count > 0:
                logger.info(f"Loaded {loaded_count} jobs into the MinHeap")