import asyncio
import os

import pytest
from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import inspect, text
from sqlalchemy.ext.asyncio import create_async_engine

from app.config import get_settings
from app.migrate import ALEMBIC_INI, CREATED_WITHOUT_ALEMBIC, migrate

POSTGRES_URL = os.getenv("TEST_POSTGRES_URL")
HEAD = ScriptDirectory.from_config(Config(ALEMBIC_INI)).get_current_head()


@pytest.fixture
def database(tmp_path, monkeypatch):
    """Point the settings at an empty database file and return a query helper."""
    url = f"sqlite+aiosqlite:///{tmp_path}/jobs.db"
    monkeypatch.setattr(get_settings(), "DATABASE_URL", url)

    def run(action):
        async def go():
            engine = create_async_engine(url)
            async with engine.begin() as connection:
                result = await connection.run_sync(action)
            await engine.dispose()
            return result
        return asyncio.run(go())

    return run


def quiet_config() -> Config:
    config = Config(ALEMBIC_INI)
    config.attributes["keep_logging"] = True
    return config


def version(connection):
    return connection.execute(text("SELECT version_num FROM alembic_version")).scalar()


def test_empty_database_gets_every_table(database):
    migrate()
    migrate()  # running it again changes nothing

    assert set(database(lambda c: inspect(c).get_table_names())) == {"jobs", "dead_letter_jobs", "alembic_version"}
    assert database(version) == HEAD


def test_database_created_by_the_old_worker_keeps_its_data(database):
    config = quiet_config()
    command.upgrade(config, CREATED_WITHOUT_ALEMBIC)
    database(lambda c: c.execute(text("DROP TABLE alembic_version")))
    database(lambda c: c.execute(text(
        "INSERT INTO dead_letter_jobs (id, original_job_id, type, payload, failed_at) "
        "VALUES ('a', 'b', 'email', '{}', '2026-01-01')"
    )))

    migrate()

    assert database(version) == HEAD
    assert database(lambda c: c.execute(text("SELECT count(*) FROM dead_letter_jobs")).scalar()) == 1


@pytest.mark.skipif(not POSTGRES_URL, reason="SQLite has no UUID type, so this needs TEST_POSTGRES_URL")
def test_models_and_migrations_agree(monkeypatch):
    """Fails if someone changes a model and forgets the migration."""
    async def empty_database():
        engine = create_async_engine(POSTGRES_URL)
        async with engine.begin() as connection:
            await connection.execute(text("DROP SCHEMA public CASCADE"))
            await connection.execute(text("CREATE SCHEMA public"))
        await engine.dispose()

    monkeypatch.setattr(get_settings(), "DATABASE_URL", POSTGRES_URL)
    asyncio.run(empty_database())
    try:
        migrate()
        command.check(quiet_config())
    finally:
        asyncio.run(empty_database())
