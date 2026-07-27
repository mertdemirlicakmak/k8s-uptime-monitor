"""Incident open/close transitions.

Called once per recorded check. Reads the recent check history rather than any
running counter, so the decision is always derivable from stored facts and
cannot drift. See DECISIONS.md.
"""

from datetime import UTC, datetime

from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.alerting import EVENT_OPENED, EVENT_RESOLVED, AlertEvent
from app.logging import get_logger
from app.models import (
    INCIDENT_KIND_HTTP,
    INCIDENT_KIND_TLS_EXPIRY,
    CheckResult,
    Incident,
    Monitor,
)
from app.probe.evaluation import tls_expiring_soon

log = get_logger(__name__)


async def get_open_incident(
    session: AsyncSession, monitor_id: int, kind: str
) -> Incident | None:
    """The currently unresolved incident of this kind, if any.

    The database guarantees there is at most one, via a partial unique index.
    """
    return (
        await session.execute(
            select(Incident).where(
                Incident.monitor_id == monitor_id,
                Incident.kind == kind,
                Incident.resolved_at.is_(None),
            )
        )
    ).scalar_one_or_none()


async def count_trailing_failures(
    session: AsyncSession, monitor_id: int, limit: int
) -> int:
    """How many of the most recent checks failed, consecutively, working back
    from the newest.

    Ordered by id as well as timestamp: rows written inside one transaction
    share the same now() value, so the timestamp alone is not a total order.
    """
    rows = (
        (
            await session.execute(
                select(CheckResult.success)
                .where(CheckResult.monitor_id == monitor_id)
                .order_by(CheckResult.checked_at.desc(), CheckResult.id.desc())
                .limit(limit)
            )
        )
        .scalars()
        .all()
    )

    streak = 0
    for success in rows:
        if success:
            break
        streak += 1
    return streak


async def apply_incident_transitions(
    session: AsyncSession,
    monitor: Monitor,
    result: CheckResult,
    *,
    failure_threshold: int,
    tls_warning_days: int,
) -> list[AlertEvent]:
    """Open or close incidents in response to one recorded check.

    `result` must already be flushed to the session so that it is visible to
    the trailing-failure query. Returns the alerts to send once the caller has
    committed — never sends them here, because an alert for a transaction that
    later rolls back would be a lie.
    """
    events: list[AlertEvent] = []
    events.extend(
        await _apply_http_transitions(
            session, monitor, result, failure_threshold=failure_threshold
        )
    )
    events.extend(
        await _apply_tls_transitions(
            session, monitor, result, tls_warning_days=tls_warning_days
        )
    )
    return events


async def _apply_http_transitions(
    session: AsyncSession,
    monitor: Monitor,
    result: CheckResult,
    *,
    failure_threshold: int,
) -> list[AlertEvent]:
    open_incident = await get_open_incident(session, monitor.id, INCIDENT_KIND_HTTP)

    if result.success:
        # Close on the first success, regardless of how long the outage ran.
        if open_incident is not None:
            return [_close(open_incident, monitor)]
        return []

    if open_incident is not None:
        # Already down and already reported. Nothing to say.
        return []

    streak = await count_trailing_failures(session, monitor.id, failure_threshold)
    if streak < failure_threshold:
        log.debug(
            "failure_below_threshold",
            monitor=monitor.name,
            streak=streak,
            threshold=failure_threshold,
        )
        return []

    cause = result.error or "check failed"
    incident = await _open(
        session,
        monitor,
        kind=INCIDENT_KIND_HTTP,
        cause=f"{failure_threshold} consecutive failed checks: {cause}",
    )
    return [_opened(incident, monitor)] if incident else []


async def _apply_tls_transitions(
    session: AsyncSession,
    monitor: Monitor,
    result: CheckResult,
    *,
    tls_warning_days: int,
) -> list[AlertEvent]:
    days = result.tls_days_remaining

    # No certificate data: a plain-HTTP monitor or a handshake that did not
    # complete. Never resolve an open certificate incident on missing data —
    # that would silently clear a warning the moment the site went down.
    if days is None:
        return []

    open_incident = await get_open_incident(session, monitor.id, INCIDENT_KIND_TLS_EXPIRY)

    if tls_expiring_soon(days, tls_warning_days):
        if open_incident is not None:
            return []
        incident = await _open(
            session,
            monitor,
            kind=INCIDENT_KIND_TLS_EXPIRY,
            cause=f"TLS certificate expires in {days} days (threshold {tls_warning_days})",
        )
        return [_opened(incident, monitor)] if incident else []

    # Certificate is healthy again, presumably renewed.
    if open_incident is not None:
        return [_close(open_incident, monitor)]
    return []


async def _open(
    session: AsyncSession, monitor: Monitor, *, kind: str, cause: str
) -> Incident | None:
    """Insert an incident, tolerating a concurrent worker that beat us to it.

    The partial unique index is the real guard. Catching its violation inside a
    savepoint keeps the surrounding transaction usable, so a lost race costs
    one skipped alert rather than a failed cycle.
    """
    incident = Incident(monitor_id=monitor.id, kind=kind, cause=cause)
    try:
        async with session.begin_nested():
            session.add(incident)
            await session.flush()
    except IntegrityError:
        log.info(
            "incident_open_raced",
            monitor=monitor.name,
            kind=kind,
            detail="another worker opened this incident first",
        )
        return None

    log.info(
        "incident_opened",
        monitor=monitor.name,
        monitor_id=monitor.id,
        incident_id=incident.id,
        kind=kind,
        cause=cause,
    )
    return incident


def _close(incident: Incident, monitor: Monitor) -> AlertEvent:
    incident.resolved_at = datetime.now(UTC)
    log.info(
        "incident_resolved",
        monitor=monitor.name,
        monitor_id=monitor.id,
        incident_id=incident.id,
        kind=incident.kind,
        duration_seconds=round((incident.resolved_at - incident.started_at).total_seconds(), 1),
    )
    return AlertEvent(
        event=EVENT_RESOLVED,
        incident_id=incident.id,
        incident_kind=incident.kind,
        monitor_id=monitor.id,
        monitor_name=monitor.name,
        monitor_url=monitor.url,
        cause=incident.cause,
        started_at=incident.started_at,
        resolved_at=incident.resolved_at,
    )


def _opened(incident: Incident, monitor: Monitor) -> AlertEvent:
    return AlertEvent(
        event=EVENT_OPENED,
        incident_id=incident.id,
        incident_kind=incident.kind,
        monitor_id=monitor.id,
        monitor_name=monitor.name,
        monitor_url=monitor.url,
        cause=incident.cause,
        started_at=incident.started_at,
        resolved_at=None,
    )
