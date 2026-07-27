"""One monitoring cycle: select what is due, probe it, record it, react to it.

A cycle runs in two phases. Probing happens concurrently because it is entirely
network-bound and one slow target should not delay the others. Persistence then
happens sequentially, committing per monitor, so that a database error while
recording one monitor cannot roll back another monitor's result and so the
cycle never holds more than one connection from the pool.
"""

import asyncio
from dataclasses import dataclass, field
from datetime import UTC, datetime

from sqlalchemy import or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.alerting import AlertEvent, send_all
from app.config import get_settings
from app.db import session_scope
from app.logging import get_logger
from app.models import CheckResult, Monitor
from app.probe import ProbeOutcome, evaluate, probe

log = get_logger(__name__)


@dataclass
class CycleReport:
    due: int = 0
    checked: int = 0
    succeeded: int = 0
    failed: int = 0
    incidents_opened: int = 0
    incidents_resolved: int = 0
    # Monitors whose result could not be recorded. Distinct from `failed`,
    # which counts monitors that are legitimately down.
    errors: int = 0
    monitor_errors: list[str] = field(default_factory=list)

    def as_log_fields(self) -> dict:
        return {
            "due": self.due,
            "checked": self.checked,
            "succeeded": self.succeeded,
            "failed": self.failed,
            "incidents_opened": self.incidents_opened,
            "incidents_resolved": self.incidents_resolved,
            "errors": self.errors,
        }


async def select_due_monitors(session: AsyncSession) -> list[Monitor]:
    """Enabled monitors whose interval has elapsed.

    A monitor that has never been checked (`last_checked_at IS NULL`) is always
    due. Comparison happens in the database so every worker uses one clock.
    """
    stmt = (
        select(Monitor)
        .where(
            Monitor.enabled.is_(True),
            or_(
                Monitor.last_checked_at.is_(None),
                text(
                    "monitor.last_checked_at "
                    "+ (monitor.check_interval_seconds * interval '1 second') <= now()"
                ),
            ),
        )
        .order_by(Monitor.id)
    )
    return list((await session.execute(stmt)).scalars().all())


async def _probe_all(monitors: list[Monitor], max_concurrency: int) -> dict[int, ProbeOutcome]:
    """Probe every monitor concurrently, bounded by a semaphore."""
    semaphore = asyncio.Semaphore(max_concurrency)

    async def one(monitor: Monitor) -> tuple[int, ProbeOutcome]:
        async with semaphore:
            outcome = await probe(monitor.url, monitor.timeout_seconds)
            return monitor.id, outcome

    # probe() never raises, so gather cannot partially fail here; return_exceptions
    # guards against a bug in that promise rather than an expected condition.
    results = await asyncio.gather(*(one(m) for m in monitors), return_exceptions=True)

    outcomes: dict[int, ProbeOutcome] = {}
    for monitor, result in zip(monitors, results, strict=True):
        if isinstance(result, BaseException):
            log.error("probe_task_crashed", monitor=monitor.name, error=str(result))
            outcomes[monitor.id] = ProbeOutcome(error=f"probe crashed: {result}")
        else:
            outcomes[result[0]] = result[1]
    return outcomes


async def run_cycle() -> CycleReport:
    """Run one full cycle. Returns a report; raises only on failures that make
    the whole cycle meaningless, such as being unable to read the monitor list."""
    settings = get_settings()
    report = CycleReport()

    # Imported here so that a module-level import cycle cannot form between
    # incidents (which imports models) and this module.
    from app.incidents import apply_incident_transitions

    async with session_scope() as session:
        monitors = await select_due_monitors(session)
        report.due = len(monitors)

        if not monitors:
            log.info("cycle_completed", **report.as_log_fields(), reason="no monitors due")
            return report

        log.info("probing", count=len(monitors), concurrency=settings.worker_max_concurrency)
        outcomes = await _probe_all(monitors, settings.worker_max_concurrency)

        for monitor in monitors:
            outcome = outcomes[monitor.id]
            evaluation = evaluate(outcome, monitor.expected_status_code)
            events: list[AlertEvent] = []

            try:
                result = CheckResult(
                    monitor_id=monitor.id,
                    checked_at=datetime.now(UTC),
                    success=evaluation.success,
                    status_code=outcome.status_code,
                    response_time_ms=outcome.response_time_ms,
                    error=evaluation.error,
                    tls_days_remaining=outcome.tls_days_remaining,
                )
                session.add(result)
                # Flush so the trailing-failure query sees this check.
                await session.flush()

                events = await apply_incident_transitions(
                    session,
                    monitor,
                    result,
                    failure_threshold=settings.failure_threshold,
                    tls_warning_days=settings.tls_expiry_warning_days,
                )

                monitor.last_checked_at = result.checked_at
                await session.commit()

            except Exception as exc:  # noqa: BLE001 - isolate one monitor's failure
                await session.rollback()
                report.errors += 1
                report.monitor_errors.append(monitor.name)
                log.error(
                    "monitor_persist_failed",
                    monitor=monitor.name,
                    monitor_id=monitor.id,
                    error=str(exc),
                    error_type=type(exc).__name__,
                    exc_info=True,
                )
                continue

            report.checked += 1
            if evaluation.success:
                report.succeeded += 1
            else:
                report.failed += 1
            report.incidents_opened += sum(1 for e in events if e.event == "incident.opened")
            report.incidents_resolved += sum(1 for e in events if e.event == "incident.resolved")

            log.info(
                "check_recorded",
                monitor=monitor.name,
                monitor_id=monitor.id,
                success=evaluation.success,
                status_code=outcome.status_code,
                response_time_ms=outcome.response_time_ms,
                tls_days_remaining=outcome.tls_days_remaining,
                error=evaluation.error,
            )

            # Alerts go out only after the transaction is durable.
            if events:
                await send_all(events)

    log.info("cycle_completed", **report.as_log_fields())
    return report
