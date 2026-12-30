import asyncio
import secrets

import structlog
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from app.models.job import Job, JobStatus

logger = structlog.get_logger(__name__)

# Workers from before jobs.worker_id existed all share this lock while they live.
OLD_WORKER_LOCK_KEY = 730_124_401


class WorkerPresence:
    """Marks this worker as alive, and rescues jobs left behind by dead ones.

    A job is PROCESSING from the moment it enters the in-memory heap. If the
    worker dies, the heap is lost and nothing would ever pick that job up again.

    Every worker therefore holds a Postgres advisory lock on its own ID while it
    lives. Postgres releases it if the worker dies. Getting the lock of another
    worker proves that it is dead, so its jobs can go back to PENDING.
    """

    def __init__(self, engine: AsyncEngine, interval: float = 30):
        self.worker_id = secrets.randbits(63)  # fits a signed BIGINT
        self.interval = interval
        self._engine = engine
        # SQLite has no advisory locks. It is only meant for a single worker.
        self._uses_locks = engine.dialect.name == "postgresql"
        self._connection: AsyncConnection | None = None
        self._task: asyncio.Task | None = None

    async def start(self) -> int:
        """Call before polling starts. Returns how many jobs were rescued."""
        await self._connect()
        rescued = await self._rescue_jobs()
        if self._uses_locks:
            self._task = asyncio.create_task(self._keep_rescuing())
        return rescued

    async def stop(self):
        if self._task:
            self._task.cancel()
            await asyncio.gather(self._task, return_exceptions=True)
            self._task = None
        await self._disconnect()

    async def _connect(self):
        # This connection stays open, because the lock belongs to it.
        self._connection = await self._engine.connect()
        if not self._uses_locks:
            return
        try:
            async with self._connection.begin():
                await self._connection.execute(select(func.pg_advisory_lock(self.worker_id)))
        except BaseException:
            await self._disconnect()
            raise

    async def _disconnect(self):
        if self._connection is None:
            return
        connection, self._connection = self._connection, None
        if self._uses_locks:
            # The pool would keep the connection, and the lock, open.
            await connection.invalidate()
        await connection.close()

    async def _keep_rescuing(self):
        while True:
            await asyncio.sleep(self.interval)
            try:
                await self._check()
            except Exception as e:
                logger.error(f"Could not look for jobs of dead workers: {e}")

    async def _check(self) -> int:
        if self._connection is not None:
            try:
                return await self._rescue_jobs()
            except Exception as e:
                # The lock is gone if the connection dropped, so start afresh.
                logger.warning(f"Taking the worker lock again after an error: {e}")
                await self._disconnect()
        await self._connect()
        return await self._rescue_jobs()

    async def _rescue_jobs(self) -> int:
        async with self._connection.begin():
            owners = (await self._connection.scalars(
                select(Job.worker_id)
                .where(Job.status == JobStatus.PROCESSING, Job.worker_id.is_distinct_from(self.worker_id))
                .distinct()
            )).all()

        rescued = 0
        for owner in owners:
            rescued += await self._rescue_jobs_of(owner)
        if rescued:
            logger.warning(f"Rescued {rescued} jobs left in PROCESSING by a stopped worker.")
        return rescued

    async def _rescue_jobs_of(self, owner: int | None) -> int:
        # The commit at the end of this block also releases the owner's lock.
        async with self._connection.begin():
            if self._uses_locks:
                key = OLD_WORKER_LOCK_KEY if owner is None else owner
                if not await self._connection.scalar(select(func.pg_try_advisory_xact_lock(key))):
                    return 0

            # A locked row is still being run, by a worker that lost its lock.
            jobs = (
                select(Job.id)
                .where(Job.status == JobStatus.PROCESSING, Job.worker_id == owner)
                .with_for_update(skip_locked=True)
            )
            result = await self._connection.execute(
                update(Job)
                .where(Job.id.in_(jobs))
                .values(status=JobStatus.PENDING, worker_id=None)
            )
            return result.rowcount
