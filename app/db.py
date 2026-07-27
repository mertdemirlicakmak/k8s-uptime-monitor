"""Async engine, session factory, and the database-level primitives the worker
and API both need: a liveness ping and a cross-process advisory lock.
"""

import asyncio
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from sqlalchemy import text
from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)

from app.config import get_settings
from app.logging import get_logger

log = get_logger(__name__)

# Fixed key for the worker's advisory lock. Arbitrary but must never change,
# or two differently-versioned workers would not exclude each other.
WORKER_CYCLE_LOCK_KEY = 8_140_723_001

_engine: AsyncEngine | None = None
_sessionmaker: async_sessionmaker[AsyncSession] | None = None


def get_engine() -> AsyncEngine:
    global _engine
    if _engine is None:
        settings = get_settings()
        _engine = create_async_engine(
            settings.database_url,
            pool_size=settings.db_pool_size,
            max_overflow=settings.db_max_overflow,
            # Recycle before typical proxy/idle timeouts so a pooled connection
            # that died quietly is replaced rather than handed out.
            pool_pre_ping=True,
            pool_recycle=1800,
            echo=False,
        )
    return _engine


def get_sessionmaker() -> async_sessionmaker[AsyncSession]:
    global _sessionmaker
    if _sessionmaker is None:
        _sessionmaker = async_sessionmaker(
            bind=get_engine(),
            expire_on_commit=False,
            autoflush=False,
        )
    return _sessionmaker


async def dispose_engine() -> None:
    """Close pooled connections. Called on API shutdown and worker exit."""
    global _engine, _sessionmaker
    if _engine is not None:
        await _engine.dispose()
    _engine = None
    _sessionmaker = None


@asynccontextmanager
async def session_scope() -> AsyncIterator[AsyncSession]:
    """A session that commits on clean exit and rolls back on exception."""
    async with get_sessionmaker()() as session:
        try:
            yield session
            await session.commit()
        except Exception:
            await session.rollback()
            raise


async def ping() -> bool:
    """True if the database answers a trivial query. Used by /ready."""
    try:
        async with get_engine().connect() as conn:
            await conn.execute(text("SELECT 1"))
        return True
    except Exception as exc:  # noqa: BLE001 - readiness must never raise
        log.warning("db_ping_failed", error=str(exc), error_type=type(exc).__name__)
        return False


async def wait_for_database(timeout_seconds: float, initial_backoff: float = 0.5) -> None:
    """Block until the database is reachable, or raise TimeoutError.

    The worker calls this at startup. A database that is merely slow to come up
    (compose ordering, a rolling restart) should not fail the run; a database
    that is genuinely gone should fail it quickly and visibly rather than
    leaving the process hanging forever.
    """
    deadline = time.monotonic() + timeout_seconds
    backoff = initial_backoff
    attempt = 0
    last_error: Exception | None = None

    while True:
        attempt += 1
        try:
            async with get_engine().connect() as conn:
                await conn.execute(text("SELECT 1"))
            if attempt > 1:
                log.info("database_reachable", attempts=attempt)
            return
        except Exception as exc:  # noqa: BLE001 - retried deliberately
            last_error = exc
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise TimeoutError(
                    f"database unreachable after {timeout_seconds}s "
                    f"({attempt} attempts): {last_error}"
                ) from last_error
            sleep_for = min(backoff, remaining)
            log.warning(
                "database_unreachable_retrying",
                attempt=attempt,
                sleep_seconds=round(sleep_for, 2),
                error=str(exc),
            )
            await asyncio.sleep(sleep_for)
            backoff = min(backoff * 2, 5.0)


@asynccontextmanager
async def advisory_lock(key: int = WORKER_CYCLE_LOCK_KEY) -> AsyncIterator[bool]:
    """Try to take a session-scoped PostgreSQL advisory lock.

    Yields True if acquired, False if another process holds it. This is what
    stops a slow worker cycle from overlapping the next scheduled one. The lock
    is session-scoped, so it is released when the connection closes even if the
    process is killed without unlocking.
    """
    async with get_engine().connect() as conn:
        acquired = bool(
            (
                await conn.execute(text("SELECT pg_try_advisory_lock(:key)"), {"key": key})
            ).scalar()
        )
        try:
            yield acquired
        finally:
            if acquired:
                try:
                    await conn.execute(text("SELECT pg_advisory_unlock(:key)"), {"key": key})
                except Exception as exc:  # noqa: BLE001
                    # Connection already gone: PostgreSQL drops the lock itself.
                    log.warning("advisory_unlock_failed", error=str(exc))
