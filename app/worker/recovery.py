import structlog
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncConnection, AsyncEngine

from app.models.job import Job, JobStatus

logger = structlog.get_logger(__name__)

# Any fixed number works, as long as nothing else in this database uses it.
WORKER_LOCK_KEY = 730_124_401


class WorkerPresence:
    """Marks this worker as alive, and rescues jobs left behind by a crash.

    A job is PROCESSING from the moment it enters the in-memory heap. If the
    worker dies, the heap is lost and nothing would ever pick that job up again.

    Resetting those jobs is only safe when no other worker is running, because
    they might be in *its* heap. Every worker therefore holds a shared Postgres
    advisory lock while it lives. Postgres releases it if the worker dies.
    Getting the lock exclusively proves that no other worker is alive.
    """

    def __init__(self, engine: AsyncEngine):
        self._engine = engine
        self._connection: AsyncConnection | None = None

    async def start(self) -> int:
        """Call before polling starts. Returns how many jobs were rescued."""
        # This connection stays open, because the lock belongs to it.
        self._connection = connection = await self._engine.connect()
        uses_locks = connection.dialect.name == "postgresql"

        alone = True
        if uses_locks:
            alone = await connection.scalar(select(func.pg_try_advisory_lock(WORKER_LOCK_KEY)))

        rescued = 0
        if alone:
            result = await connection.execute(
                update(Job)
                .where(Job.status == JobStatus.PROCESSING)
                .values(status=JobStatus.PENDING)
            )
            rescued = result.rowcount
        else:
            logger.info("Another worker is running. Leaving PROCESSING jobs alone.")
        # Commit before giving up the exclusive lock, so that another worker
        # cannot start and claim jobs while this update is still open.
        await connection.commit()

        if uses_locks:
            await connection.execute(select(func.pg_advisory_lock_shared(WORKER_LOCK_KEY)))
            if alone:
                await connection.execute(select(func.pg_advisory_unlock(WORKER_LOCK_KEY)))
            await connection.commit()

        if rescued:
            logger.warning(f"Rescued {rescued} jobs left in PROCESSING by a stopped worker.")
        return rescued

    async def stop(self):
        if self._connection is None:
            return
        if self._connection.dialect.name == "postgresql":
            # The pool would keep the connection, and the lock, open.
            await self._connection.invalidate()
        await self._connection.close()
        self._connection = None
