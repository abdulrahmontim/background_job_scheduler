"""Bring the database up to the newest migration.

Usage: uv run python -m app.migrate
"""
import asyncio
from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy import inspect
from sqlalchemy.ext.asyncio import create_async_engine

from app.config import get_settings

ALEMBIC_INI = Path(__file__).resolve().parent.parent / "alembic.ini"

# Before migrations ran on deploy, the worker created the tables itself. Such a
# database looks exactly like this revision. Never change it to a newer one.
CREATED_WITHOUT_ALEMBIC = "3f564744aa3a"


async def _existing_tables() -> set[str]:
    engine = create_async_engine(get_settings().DATABASE_URL)
    try:
        async with engine.connect() as connection:
            return set(await connection.run_sync(lambda sync: inspect(sync).get_table_names()))
    finally:
        await engine.dispose()


def migrate() -> None:
    config = Config(ALEMBIC_INI)
    config.attributes["keep_logging"] = True

    tables = asyncio.run(_existing_tables())
    if "jobs" in tables and "alembic_version" not in tables:
        command.stamp(config, CREATED_WITHOUT_ALEMBIC)
    command.upgrade(config, "head")


if __name__ == "__main__":
    migrate()
    print("Database is up to date.")
