import asyncio
import os
import logging
import signal
import sys
from dotenv import load_dotenv
from sqlalchemy.exc import ProgrammingError
import structlog

from app.logging_config import configure_logging
configure_logging()

logging.getLogger("sqlalchemy.engine").setLevel(logging.WARNING)

from app.database import engine, Base
from app.models import dlq, job  # noqa: F401  registers the tables on Base
from app.scheduler.heap import MinHeap
from app.scheduler.manager import JobPoller
from app.worker.recovery import WorkerPresence
from app.worker.worker import WorkerEngine
from app.config import get_settings

logger = structlog.get_logger(__name__)

async def init_db():
    """Ensure tables exist, safely ignoring if the Postgres Enum already exists."""
    try:
        async with engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
            logger.info("Database schemas verified.")
    except ProgrammingError as e:
        if "already exists" in str(e):
            logger.info("Schema or Enum already exists. Proceeding...")
        else:
            raise e

async def main():
    print("\n--- Booting Execution Pipeline ---")
    if sys.platform != "win32":
        # "docker stop" sends SIGTERM. Treat it like Ctrl+C.
        asyncio.get_running_loop().add_signal_handler(signal.SIGTERM, asyncio.current_task().cancel)
    
    # 1. Safely initialize tables
    await init_db()
    
    # 2. Initialize the shared memory architecture
    heap = MinHeap()
    
    # 3. Boot the Producer (polls DB every 3 seconds) and Consumer
    loader = JobPoller(heap, poll_interval=get_settings().WORKER_POLL_INTERVAL)
    worker = WorkerEngine(heap)

    # Rescue jobs from a crashed worker before polling begins
    presence = WorkerPresence(engine)
    await presence.start()

    # 4. Run both infinite loops side-by-side
    try:
        await asyncio.gather(
            loader.start(),
            worker.start()
        )
    except asyncio.CancelledError:
        pass
    finally:
        await presence.stop()

if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\n🛑 Pipeline shut down by user (Ctrl+C).")