"""Test fixtures.

Tests run against a real PostgreSQL in a container, with the schema created by
the real Alembic migrations. Mocking the database would not exercise the
partial unique index, the check constraints, or the cascade behaviour — which
is where the incident invariants actually live.

Only tests that ask for a database fixture start the container; the pure
evaluation tests run without Docker at all.
"""

import os
from collections.abc import AsyncIterator, Iterator

import pytest
from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import NullPool
from testcontainers.postgres import PostgresContainer

import app.db as db_module
from alembic import command
from alembic.config import Config
from app.config import get_settings

REPO_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


@pytest.fixture(autouse=True)
def _base_settings(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Deterministic settings, and alerting switched off.

    An unset webhook URL makes send_incident_alert a no-op, so no test can
    accidentally make a network call to a real endpoint.
    """
    monkeypatch.delenv("UPTIME_ALERT_WEBHOOK_URL", raising=False)
    monkeypatch.setenv("UPTIME_FAILURE_THRESHOLD", "3")
    monkeypatch.setenv("UPTIME_TLS_EXPIRY_WARNING_DAYS", "14")
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


@pytest.fixture(scope="session")
def database_url() -> Iterator[str]:
    """A throwaway PostgreSQL with the migrations applied.

    Session-scoped because starting a container per test would dominate the
    runtime; isolation between tests comes from truncation instead.
    """
    with PostgresContainer("postgres:16-alpine", driver="asyncpg") as container:
        url = container.get_connection_url()
        os.environ["UPTIME_DATABASE_URL"] = url
        get_settings.cache_clear()

        # The real migrations, not metadata.create_all, so a schema bug in a
        # migration fails the suite.
        alembic_cfg = Config(os.path.join(REPO_ROOT, "alembic.ini"))
        alembic_cfg.set_main_option("script_location", os.path.join(REPO_ROOT, "alembic"))
        command.upgrade(alembic_cfg, "head")

        yield url

        os.environ.pop("UPTIME_DATABASE_URL", None)
        get_settings.cache_clear()


@pytest.fixture
async def db_engine(database_url: str, monkeypatch: pytest.MonkeyPatch):
    """A fresh engine per test.

    Function-scoped and NullPool on purpose: pytest-asyncio gives each test its
    own event loop, and an asyncpg connection is bound to the loop that created
    it. A session-scoped engine would hand a second test a connection belonging
    to a closed loop.
    """
    monkeypatch.setenv("UPTIME_DATABASE_URL", database_url)
    get_settings.cache_clear()

    engine = create_async_engine(database_url, poolclass=NullPool)
    async with engine.begin() as conn:
        # Truncating monitor cascades to check_result and incident, so ids are
        # predictable and no test sees another's rows.
        await conn.execute(text("TRUNCATE monitor RESTART IDENTITY CASCADE"))
    try:
        yield engine
    finally:
        await engine.dispose()


@pytest.fixture
async def session(db_engine) -> AsyncIterator[AsyncSession]:
    maker = async_sessionmaker(bind=db_engine, expire_on_commit=False, autoflush=False)
    async with maker() as s:
        yield s


@pytest.fixture
async def worker_engine(db_engine) -> AsyncIterator[None]:
    """Reset app.db's process-wide engine around tests that call run_cycle().

    run_cycle builds its own sessions through app.db rather than taking one as
    an argument, so the module-level engine must be rebuilt inside this test's
    event loop and torn down afterwards.
    """
    await db_module.dispose_engine()
    yield
    await db_module.dispose_engine()
