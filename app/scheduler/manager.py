import asyncio
import structlog
from datetime import datetime, timezone
from sqlalchemy import select

from app.dag.resolver import dependencies_are_met
from app.database import AsyncSessionLocal
from app.models.job import Job, JobStatus
from app.scheduler.heap import MinHeap, JobNode

logger = structlog.get_logger(__name__)


class JobPoller:
    def __init__(self, heap: MinHeap, poll_interval: float = 5):
        self.heap = heap
        self.poll_interval = poll_interval
        self.is_running = False
        
    async def start(self):
        self.is_running = True
        while self.is_running:
            try:
                await self._fetch_and_load_jobs()
            except Exception as e:
                logger.error(f"Error fetching jobs: {e}")
            await asyncio.sleep(self.poll_interval)
        
    async def stop(self):
        self.is_running = False
        logger.info("Job Poller Engine stopped")
        
    async def _fetch_and_load_jobs(self):
        async with AsyncSessionLocal() as session:
            now = datetime.now(timezone.utc)

            query = select(Job).where(
                Job.status == JobStatus.PENDING,
                Job.scheduled_at <= now
            ).with_for_update(skip_locked=True)
            
            result = await session.execute(query)
            jobs = result.scalars().all()
            
            if not jobs:
                return
            
            loaded_count = 0
            for job in jobs:
                # PHASE 5.2: DAG Gatekeeper check
                if not await dependencies_are_met(session, job):
                    continue  # Skip this job, let it stay PENDING

                job.status = JobStatus.PROCESSING
                
                node = JobNode(
                    job_id=job.id,
                    effective_priority=job.effective_priority,
                    scheduled_at=job.scheduled_at,
                    created_at=job.created_at
                )
                self.heap.push(node)
                loaded_count += 1
                
            await session.commit()
            if loaded_count > 0:
                logger.info(f"Loaded {loaded_count} jobs into the MinHeap")