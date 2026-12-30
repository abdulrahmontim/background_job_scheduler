import asyncio
import structlog
import uuid
from datetime import datetime, timezone, timedelta
from sqlalchemy import select, func
from random import uniform

from app.database import AsyncSessionLocal
from app.models.dlq import DeadLetterJob
from app.models.job import Job, JobStatus
from app.scheduler.heap import MinHeap
from app.handlers.email_handler import process_email_job
from app.worker.starvation import starvation_daemon
from app.config import get_settings

logger = structlog.get_logger(__name__)
settings = get_settings()

class WorkerEngine:
    def __init__(self, heap: MinHeap, worker_id: int | None = None):
        self.worker_id = worker_id
        self.poll_interval = settings.WORKER_POLL_INTERVAL
        self.max_retries = settings.MAX_RETRIES
        self.concurrency_limit = settings.CONCURRENCY_LIMIT
        self.semaphore = asyncio.Semaphore(self.concurrency_limit)
        
        self.heap = heap
        self.is_running = False
        self._daemon_task = None
        self._tasks: set[asyncio.Task] = set()

    def _on_job_done(self, task: asyncio.Task):
        self._tasks.discard(task)
        self.semaphore.release()
        if not task.cancelled() and task.exception():
            logger.error(f"Job task crashed: {task.exception()!r}")

    async def start(self):
        self.is_running = True
        logger.info("Worker Execution Engine starting... listening for jobs.")
        
        # PHASE 5.1: Boot the Starvation Daemon
        self._daemon_task = asyncio.create_task(starvation_daemon())
        
        try:
            while self.is_running:
                if not self.heap.is_empty():
                    # Wait for a free slot before popping, so the slot always
                    # goes to the most urgent job at that moment.
                    await self.semaphore.acquire()
                    node = self.heap.pop()
                    task = asyncio.create_task(self._process_job(node.job_id))
                    self._tasks.add(task)
                    task.add_done_callback(self._on_job_done)
                else:
                    # JobPoller fills the heap, so there is nothing to do but wait.
                    await asyncio.sleep(self.poll_interval)
                    
        except asyncio.CancelledError:
            logger.info("Shutdown signal received. Stopping worker gracefully...")
        finally:
            self.is_running = False
            if self._daemon_task:
                self._daemon_task.cancel()
            if self._tasks:
                logger.info(f"Waiting for {len(self._tasks)} running jobs to finish...")
                await asyncio.gather(*self._tasks, return_exceptions=True)
            logger.info("Worker stopped.")
            
    async def stop(self):
        self.is_running = False
        if self._daemon_task:
            self._daemon_task.cancel()
        logger.info("Worker Execution Engine stopping.")

    async def _process_job(self, job_id):
        async with AsyncSessionLocal() as session:
            query = select(Job).where(
                Job.id == job_id
            ).with_for_update(skip_locked=True)
            
            result = await session.execute(query)
            job = result.scalar_one_or_none()
            
            if not job:
                return

            if job.status == JobStatus.CANCELLED:
                logger.info(f"Job {job.id} was cancelled. Skipping.")
                return

            if job.worker_id != self.worker_id:
                logger.warning(f"Job {job.id} no longer belongs to this worker. Skipping.")
                return
                
            try:
                if job.type == "email":
                    await process_email_job(job.id, job.payload)
                else:
                    raise ValueError(f"Unknown job type: {job.type}")
                    
                job.status = JobStatus.COMPLETED
                job.worker_id = None
                job.error_message = ""
                
                if job.interval:
                    new_scheduled_time = datetime.now(timezone.utc) + timedelta(seconds=job.interval)
                    
                    recurring_job = Job(
                        id=uuid.uuid4(),
                        type=job.type,
                        payload=job.payload,
                        priority=job.priority,
                        effective_priority=job.priority,
                        interval=job.interval,
                        scheduled_at=new_scheduled_time,
                        status=JobStatus.PENDING,
                        dependencies=[]
                    )
                    session.add(recurring_job)
                    logger.info(f"Recurring clone for Job {job.id} scheduled next at {new_scheduled_time}")
                    
            except Exception as e:
                job.worker_id = None
                job.retry_count += 1
                job.error_message = str(e)

                backoff_seconds = [1, 5, 25]
                idx = min(job.retry_count - 1, 2)
                delay = backoff_seconds[idx]
                backoff = delay * uniform(0.8, 1.2)
                
                if job.retry_count < self.max_retries:
                    job.scheduled_at = datetime.now(timezone.utc) + timedelta(seconds=backoff)
                    job.status = JobStatus.PENDING
                    
                    logger.warning(f"Job {job.id} failed. Retrying in {backoff:.2f}s (Attempt {job.retry_count}/{self.max_retries})")
                else:
                    job.status = JobStatus.FAILED
                    logger.error(f"Job {job.id} permanently failed (Attempt {job.retry_count}/{self.max_retries}). Routing to DLQ.")
                    
                    dlq = DeadLetterJob(
                        id=uuid.uuid4(),
                        original_job_id=job.id,
                        type=job.type,
                        payload=job.payload,
                        error_message=job.error_message
                    )
                    session.add(dlq)
                    await session.flush()  # so the count below includes this entry

                    dlq_count = await session.scalar(select(func.count(DeadLetterJob.id)))
                    if dlq_count and dlq_count >= settings.DLQ_ALERT_THRESHOLD:
                        logger.warning(f"DLQ threshold reached: {dlq_count} items (threshold={settings.DLQ_ALERT_THRESHOLD}). Alert sent to {settings.ALERT_EMAIL}")
                    
            finally:
                await session.commit()
