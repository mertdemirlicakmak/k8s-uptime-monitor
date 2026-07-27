"""Incident open/close transitions, against a real PostgreSQL.

These tests drive the same function the worker calls, so the database
constraints (the partial unique index in particular) are part of what is under
test rather than something mocked away.
"""

from datetime import UTC, datetime, timedelta

import pytest
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError

from app.alerting import EVENT_OPENED, EVENT_RESOLVED, AlertEvent
from app.incidents import (
    apply_incident_transitions,
    count_trailing_failures,
    get_open_incident,
)
from app.models import (
    INCIDENT_KIND_HTTP,
    INCIDENT_KIND_TLS_EXPIRY,
    CheckResult,
    Incident,
    Monitor,
)

BASE_TIME = datetime(2026, 1, 1, 12, 0, 0, tzinfo=UTC)


@pytest.fixture
async def monitor(session) -> Monitor:
    m = Monitor(name="example", url="https://example.com", check_interval_seconds=60)
    session.add(m)
    await session.commit()
    return m


class Recorder:
    """Records checks in order, the way the worker does, and returns alerts."""

    def __init__(self, session, monitor: Monitor):
        self.session = session
        self.monitor = monitor
        self.tick = 0

    async def record(
        self,
        *,
        success: bool,
        error: str | None = None,
        tls_days: int | None = None,
        threshold: int = 3,
        tls_warning_days: int = 14,
    ) -> list[AlertEvent]:
        self.tick += 1
        result = CheckResult(
            monitor_id=self.monitor.id,
            # Explicit increasing timestamps: relying on now() would give every
            # row in a transaction the same value.
            checked_at=BASE_TIME + timedelta(seconds=self.tick),
            success=success,
            status_code=200 if success else 500,
            response_time_ms=10,
            error=error if not success else None,
            tls_days_remaining=tls_days,
        )
        self.session.add(result)
        await self.session.flush()

        events = await apply_incident_transitions(
            self.session,
            self.monitor,
            result,
            failure_threshold=threshold,
            tls_warning_days=tls_warning_days,
        )
        await self.session.commit()
        return events


@pytest.fixture
def recorder(session, monitor) -> Recorder:
    return Recorder(session, monitor)


async def open_incidents(session, monitor_id: int, kind: str | None = None) -> list[Incident]:
    stmt = select(Incident).where(
        Incident.monitor_id == monitor_id, Incident.resolved_at.is_(None)
    )
    if kind:
        stmt = stmt.where(Incident.kind == kind)
    return list((await session.execute(stmt)).scalars().all())


class TestOpeningOnConsecutiveFailures:
    async def test_no_incident_below_threshold(self, session, monitor, recorder):
        await recorder.record(success=False, error="boom")
        await recorder.record(success=False, error="boom")

        assert await open_incidents(session, monitor.id) == []

    async def test_opens_on_the_third_consecutive_failure(self, session, monitor, recorder):
        await recorder.record(success=False, error="boom")
        await recorder.record(success=False, error="boom")
        events = await recorder.record(success=False, error="connection refused")

        incidents = await open_incidents(session, monitor.id)
        assert len(incidents) == 1
        assert incidents[0].kind == INCIDENT_KIND_HTTP
        assert incidents[0].resolved_at is None
        # The cause carries the most recent error, which is what an operator
        # reads first.
        assert "connection refused" in incidents[0].cause

        assert [e.event for e in events] == [EVENT_OPENED]
        assert events[0].monitor_name == "example"
        assert events[0].incident_kind == INCIDENT_KIND_HTTP

    async def test_a_success_resets_the_streak(self, session, monitor, recorder):
        """Failures must be consecutive; an intervening success starts over."""
        await recorder.record(success=False, error="boom")
        await recorder.record(success=False, error="boom")
        await recorder.record(success=True)
        await recorder.record(success=False, error="boom")
        await recorder.record(success=False, error="boom")

        assert await open_incidents(session, monitor.id) == []

        await recorder.record(success=False, error="boom")
        assert len(await open_incidents(session, monitor.id)) == 1

    async def test_threshold_is_configurable(self, session, monitor, recorder):
        events = await recorder.record(success=False, error="boom", threshold=1)
        assert [e.event for e in events] == [EVENT_OPENED]
        assert len(await open_incidents(session, monitor.id)) == 1

    async def test_high_threshold_is_respected(self, session, monitor, recorder):
        for _ in range(4):
            await recorder.record(success=False, error="boom", threshold=5)
        assert await open_incidents(session, monitor.id) == []

        await recorder.record(success=False, error="boom", threshold=5)
        assert len(await open_incidents(session, monitor.id)) == 1

    async def test_further_failures_do_not_open_a_second_incident(
        self, session, monitor, recorder
    ):
        for _ in range(3):
            await recorder.record(success=False, error="boom")
        first = (await open_incidents(session, monitor.id))[0]

        for _ in range(3):
            events = await recorder.record(success=False, error="boom")
            assert events == []

        incidents = await open_incidents(session, monitor.id)
        assert len(incidents) == 1
        assert incidents[0].id == first.id


class TestClosingOnSuccess:
    async def test_closes_on_the_first_success(self, session, monitor, recorder):
        for _ in range(3):
            await recorder.record(success=False, error="boom")

        events = await recorder.record(success=True)

        assert await open_incidents(session, monitor.id) == []
        assert [e.event for e in events] == [EVENT_RESOLVED]
        assert events[0].resolved_at is not None

        incident = (await session.execute(select(Incident))).scalars().one()
        assert incident.resolved_at is not None
        assert incident.resolved_at >= incident.started_at

    async def test_success_without_an_open_incident_emits_nothing(self, recorder):
        assert await recorder.record(success=True) == []

    async def test_a_new_outage_opens_a_second_incident(self, session, monitor, recorder):
        for _ in range(3):
            await recorder.record(success=False, error="first outage")
        await recorder.record(success=True)
        for _ in range(3):
            await recorder.record(success=False, error="second outage")

        all_incidents = (
            (await session.execute(select(Incident).order_by(Incident.id))).scalars().all()
        )
        assert len(all_incidents) == 2
        assert all_incidents[0].resolved_at is not None
        assert all_incidents[1].resolved_at is None
        assert "second outage" in all_incidents[1].cause


class TestTlsExpiryIncidents:
    async def test_opens_below_the_threshold(self, session, monitor, recorder):
        events = await recorder.record(success=True, tls_days=10)

        incidents = await open_incidents(session, monitor.id, INCIDENT_KIND_TLS_EXPIRY)
        assert len(incidents) == 1
        assert "10 days" in incidents[0].cause
        assert [e.event for e in events] == [EVENT_OPENED]
        assert events[0].incident_kind == INCIDENT_KIND_TLS_EXPIRY

    async def test_healthy_certificate_opens_nothing(self, session, monitor, recorder):
        await recorder.record(success=True, tls_days=90)
        assert await open_incidents(session, monitor.id) == []

    async def test_does_not_reopen_while_already_open(self, session, monitor, recorder):
        await recorder.record(success=True, tls_days=10)
        events = await recorder.record(success=True, tls_days=9)
        assert events == []
        assert len(await open_incidents(session, monitor.id, INCIDENT_KIND_TLS_EXPIRY)) == 1

    async def test_renewal_closes_the_incident(self, session, monitor, recorder):
        await recorder.record(success=True, tls_days=10)
        events = await recorder.record(success=True, tls_days=89)

        assert [e.event for e in events] == [EVENT_RESOLVED]
        assert await open_incidents(session, monitor.id, INCIDENT_KIND_TLS_EXPIRY) == []

    async def test_missing_certificate_data_leaves_an_open_incident_alone(
        self, session, monitor, recorder
    ):
        """A site going down must not silently clear its certificate warning."""
        await recorder.record(success=True, tls_days=10)
        events = await recorder.record(success=False, error="connection refused", tls_days=None)

        assert events == []
        assert len(await open_incidents(session, monitor.id, INCIDENT_KIND_TLS_EXPIRY)) == 1

    async def test_tls_and_http_incidents_coexist(self, session, monitor, recorder):
        """The whole reason `kind` exists: a certificate warning must not mask
        an outage, or vice versa."""
        await recorder.record(success=True, tls_days=5)
        for _ in range(3):
            await recorder.record(success=False, error="boom", tls_days=5)

        incidents = await open_incidents(session, monitor.id)
        assert {i.kind for i in incidents} == {INCIDENT_KIND_HTTP, INCIDENT_KIND_TLS_EXPIRY}

    async def test_recovery_closes_only_the_matching_kind(self, session, monitor, recorder):
        await recorder.record(success=True, tls_days=5)
        for _ in range(3):
            await recorder.record(success=False, error="boom", tls_days=5)

        events = await recorder.record(success=True, tls_days=5)

        assert [e.event for e in events] == [EVENT_RESOLVED]
        assert events[0].incident_kind == INCIDENT_KIND_HTTP
        remaining = await open_incidents(session, monitor.id)
        assert [i.kind for i in remaining] == [INCIDENT_KIND_TLS_EXPIRY]

    async def test_expired_certificate_counts_as_expiring(self, session, monitor, recorder):
        await recorder.record(success=True, tls_days=-2)
        assert len(await open_incidents(session, monitor.id, INCIDENT_KIND_TLS_EXPIRY)) == 1


class TestTrailingFailureCount:
    async def test_counts_only_the_trailing_run(self, session, monitor, recorder):
        await recorder.record(success=False, error="x")
        await recorder.record(success=True)
        await recorder.record(success=False, error="x")
        await recorder.record(success=False, error="x")

        assert await count_trailing_failures(session, monitor.id, 3) == 2

    async def test_empty_history_is_zero(self, session, monitor):
        assert await count_trailing_failures(session, monitor.id, 3) == 0

    async def test_is_capped_by_the_limit(self, session, monitor, recorder):
        for _ in range(6):
            await recorder.record(success=False, error="x", threshold=10)
        assert await count_trailing_failures(session, monitor.id, 3) == 3


class TestDatabaseInvariants:
    async def test_two_open_incidents_of_one_kind_are_rejected(self, session, monitor):
        """The application relies on this index; prove the index exists."""
        session.add(Incident(monitor_id=monitor.id, kind=INCIDENT_KIND_HTTP, cause="a"))
        await session.commit()

        session.add(Incident(monitor_id=monitor.id, kind=INCIDENT_KIND_HTTP, cause="b"))
        with pytest.raises(IntegrityError):
            await session.commit()
        await session.rollback()

    async def test_a_lost_race_to_open_is_survivable(self, session, monitor, recorder):
        """Simulates a second worker having opened the incident already: the
        transition must return no alert rather than fail the cycle."""
        session.add(Incident(monitor_id=monitor.id, kind=INCIDENT_KIND_HTTP, cause="raced"))
        await session.commit()
        # get_open_incident would normally see it, so hide it to force the
        # insert path to collide with the index.
        original = get_open_incident

        import app.incidents as incidents_module

        async def blind(session_, monitor_id, kind):
            if kind == INCIDENT_KIND_HTTP:
                return None
            return await original(session_, monitor_id, kind)

        incidents_module.get_open_incident = blind
        try:
            events = await recorder.record(success=False, error="boom", threshold=1)
        finally:
            incidents_module.get_open_incident = original

        assert events == []
        assert len(await open_incidents(session, monitor.id, INCIDENT_KIND_HTTP)) == 1

    async def test_deleting_a_monitor_removes_its_history(self, session, monitor, recorder):
        for _ in range(3):
            await recorder.record(success=False, error="boom")

        await session.delete(monitor)
        await session.commit()

        assert (await session.execute(select(CheckResult))).scalars().all() == []
        assert (await session.execute(select(Incident))).scalars().all() == []
