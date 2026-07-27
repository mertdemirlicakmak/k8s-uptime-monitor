"""Worker entrypoint.

    python -m app.worker --once    single cycle, then exit (the Kubernetes CronJob shape)
    python -m app.worker --loop    repeat forever with a sleep between cycles (local dev)

Exit codes:
    0  cycle completed, or was skipped because another run holds the lock
    1  the database was unreachable at startup, or a result could not be recorded
    2  bad invocation

A skipped run exits 0 deliberately: overlap is the lock doing its job, not a
failure, and a CronJob should not alarm about it.
"""

import argparse
import asyncio
import contextlib
import signal
import sys

from app.config import get_settings
from app.db import advisory_lock, dispose_engine, wait_for_database
from app.logging import configure_logging, get_logger
from app.worker.cycle import run_cycle

log = get_logger(__name__)

EXIT_OK = 0
EXIT_FAILURE = 1


def _parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        prog="python -m app.worker",
        description="Probe worker for the uptime monitoring service.",
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--once",
        action="store_true",
        help="run a single cycle and exit (for a scheduler such as a Kubernetes CronJob)",
    )
    mode.add_argument(
        "--loop",
        action="store_true",
        help="run cycles continuously, sleeping between them (for local development)",
    )
    return parser.parse_args(argv)


async def _run_guarded_cycle() -> int:
    """Take the advisory lock and run one cycle. Returns an exit code."""
    async with advisory_lock() as acquired:
        if not acquired:
            log.warning(
                "cycle_skipped",
                reason="another worker run holds the advisory lock",
                detail="the previous cycle has not finished; this is not an error",
            )
            return EXIT_OK

        report = await run_cycle()
        if report.errors:
            log.error(
                "cycle_completed_with_errors",
                errors=report.errors,
                monitors=report.monitor_errors,
            )
            return EXIT_FAILURE
        return EXIT_OK


async def run_once() -> int:
    settings = get_settings()
    try:
        await wait_for_database(settings.worker_db_startup_timeout_seconds)
    except TimeoutError as exc:
        # Fail fast and loudly. A CronJob should record this run as failed
        # rather than hang or silently record nothing.
        log.error("startup_aborted", reason="database unreachable", error=str(exc))
        return EXIT_FAILURE

    return await _run_guarded_cycle()


async def run_loop() -> int:
    settings = get_settings()
    try:
        await wait_for_database(settings.worker_db_startup_timeout_seconds)
    except TimeoutError as exc:
        log.error("startup_aborted", reason="database unreachable", error=str(exc))
        return EXIT_FAILURE

    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        with contextlib.suppress(NotImplementedError):
            loop.add_signal_handler(sig, stop.set)

    log.info("worker_started", mode="loop", interval=settings.worker_loop_interval_seconds)

    while not stop.is_set():
        try:
            await _run_guarded_cycle()
        except Exception as exc:  # noqa: BLE001
            # In loop mode a failing cycle is survivable: the database may be
            # restarting. Log it and try again next tick rather than exiting,
            # which is the opposite of the --once policy on purpose.
            log.error(
                "cycle_failed",
                error=str(exc),
                error_type=type(exc).__name__,
                exc_info=True,
            )

        with contextlib.suppress(TimeoutError):
            await asyncio.wait_for(stop.wait(), timeout=settings.worker_loop_interval_seconds)

    log.info("worker_stopped", reason="signal received")
    return EXIT_OK


async def _amain(argv: list[str] | None = None) -> int:
    args = _parse_args(argv)
    configure_logging(get_settings().log_level)
    try:
        return await (run_loop() if args.loop else run_once())
    finally:
        await dispose_engine()


def main(argv: list[str] | None = None) -> int:
    return asyncio.run(_amain(argv))


if __name__ == "__main__":
    sys.exit(main())
