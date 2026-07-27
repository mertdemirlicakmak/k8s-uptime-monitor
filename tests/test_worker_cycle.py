"""Worker cycle: due-selection and an end-to-end run against a real HTTP server.

The HTTP server is a real socket rather than a mocked transport, so timeouts,
status codes, and connection refusal behave the way they will in production.
"""

import threading
from datetime import UTC, datetime, timedelta
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest
from sqlalchemy import select, update

from app.models import CheckResult, Incident, Monitor
from app.worker.cycle import run_cycle, select_due_monitors

pytestmark = pytest.mark.usefixtures("worker_engine")


class _Handler(BaseHTTPRequestHandler):
    status_code = 200

    def do_GET(self):  # noqa: N802 - name fixed by BaseHTTPRequestHandler
        self.send_response(type(self).status_code)
        self.end_headers()
        self.wfile.write(b"ok")

    def log_message(self, *args):
        pass  # keep the test output clean


@pytest.fixture
def http_server():
    """A real local HTTP server whose status code the test can change."""
    _Handler.status_code = 200
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    yield server
    server.shutdown()
    server.server_close()


@pytest.fixture
def base_url(http_server) -> str:
    host, port = http_server.server_address[:2]
    return f"http://{host}:{port}"


async def make_due(session, monitor: Monitor, **values) -> None:
    """Force a monitor to be due again without waiting out its interval.

    Written as an explicit UPDATE because run_cycle uses its own session: the
    copy of the monitor held here is stale, so assigning to the attribute would
    not always produce a flush.
    """
    await session.execute(
        update(Monitor).where(Monitor.id == monitor.id).values(last_checked_at=None, **values)
    )
    await session.commit()
    # Awaited refresh rather than expire_all(): an expired attribute would be
    # lazy-loaded from sync context on next access, which async SQLAlchemy
    # cannot do.
    await session.refresh(monitor)


async def add_monitor(session, **kwargs) -> Monitor:
    defaults = {
        "name": "example",
        "url": "http://127.0.0.1:1/unused",
        "check_interval_seconds": 60,
        "timeout_seconds": 5,
    }
    m = Monitor(**(defaults | kwargs))
    session.add(m)
    await session.commit()
    return m


class TestDueSelection:
    async def test_a_never_checked_monitor_is_due(self, session):
        await add_monitor(session, name="fresh")
        due = await select_due_monitors(session)
        assert [m.name for m in due] == ["fresh"]

    async def test_a_recently_checked_monitor_is_not_due(self, session):
        await add_monitor(
            session,
            name="recent",
            check_interval_seconds=300,
            last_checked_at=datetime.now(UTC) - timedelta(seconds=30),
        )
        assert await select_due_monitors(session) == []

    async def test_a_monitor_past_its_interval_is_due(self, session):
        await add_monitor(
            session,
            name="stale",
            check_interval_seconds=60,
            last_checked_at=datetime.now(UTC) - timedelta(seconds=90),
        )
        due = await select_due_monitors(session)
        assert [m.name for m in due] == ["stale"]

    async def test_a_disabled_monitor_is_never_due(self, session):
        await add_monitor(session, name="off", enabled=False)
        assert await select_due_monitors(session) == []

    async def test_intervals_are_honoured_per_monitor(self, session):
        """The point of due-selection: one cycle serves monitors with
        different intervals without checking all of them."""
        stale_ts = datetime.now(UTC) - timedelta(seconds=90)
        await add_monitor(session, name="fast", check_interval_seconds=30, last_checked_at=stale_ts)
        await add_monitor(
            session, name="slow", check_interval_seconds=3600, last_checked_at=stale_ts
        )

        due = await select_due_monitors(session)
        assert [m.name for m in due] == ["fast"]


class TestRunCycle:
    async def test_records_a_successful_check(self, session, base_url):
        monitor = await add_monitor(session, url=base_url, expected_status_code=200)

        report = await run_cycle()

        assert (report.due, report.checked, report.succeeded, report.failed) == (1, 1, 1, 0)
        assert report.errors == 0

        result = (await session.execute(select(CheckResult))).scalars().one()
        assert result.success is True
        assert result.status_code == 200
        assert result.response_time_ms is not None and result.response_time_ms >= 0
        assert result.error is None
        # Plain HTTP: no certificate to report on.
        assert result.tls_days_remaining is None

        await session.refresh(monitor)
        assert monitor.last_checked_at is not None

    async def test_records_an_unexpected_status_as_a_failure(self, session, base_url):
        _Handler.status_code = 503
        await add_monitor(session, url=base_url, expected_status_code=200)

        report = await run_cycle()

        assert (report.succeeded, report.failed) == (0, 1)
        result = (await session.execute(select(CheckResult))).scalars().one()
        assert result.success is False
        assert result.status_code == 503
        assert result.error == "expected status 200, got 503"

    async def test_records_a_connection_failure_with_no_status_code(self, session):
        # Port 1 on loopback: nothing listens there, so the connection is refused.
        await add_monitor(session, url="http://127.0.0.1:1/", timeout_seconds=2)

        report = await run_cycle()

        assert (report.succeeded, report.failed) == (0, 1)
        result = (await session.execute(select(CheckResult))).scalars().one()
        assert result.success is False
        assert result.status_code is None
        assert result.error  # a reason was captured, not an empty string

    async def test_three_failing_cycles_open_one_incident(self, session):
        monitor = await add_monitor(session, url="http://127.0.0.1:1/", timeout_seconds=2)

        for _ in range(3):
            await make_due(session, monitor)
            await run_cycle()

        incidents = (await session.execute(select(Incident))).scalars().all()
        assert len(incidents) == 1
        assert incidents[0].resolved_at is None
        assert "3 consecutive failed checks" in incidents[0].cause
        assert len((await session.execute(select(CheckResult))).scalars().all()) == 3

    async def test_a_recovery_cycle_resolves_the_incident(self, session, base_url):
        monitor = await add_monitor(session, url="http://127.0.0.1:1/", timeout_seconds=2)
        for _ in range(3):
            await make_due(session, monitor)
            await run_cycle()

        # Point the monitor at the working server and check again.
        await make_due(session, monitor, url=base_url)
        report = await run_cycle()

        assert report.incidents_resolved == 1
        incident = (await session.execute(select(Incident))).scalars().one()
        assert incident.resolved_at is not None

    async def test_a_cycle_with_nothing_due_does_no_work(self, session):
        await add_monitor(
            session,
            check_interval_seconds=3600,
            last_checked_at=datetime.now(UTC),
        )
        report = await run_cycle()
        assert (report.due, report.checked) == (0, 0)
        assert (await session.execute(select(CheckResult))).scalars().all() == []

    async def test_one_broken_monitor_does_not_stop_the_others(self, session, base_url):
        """Isolation: a monitor whose target is unreachable still gets a row,
        and the healthy monitor in the same cycle is unaffected."""
        await add_monitor(session, name="broken", url="http://127.0.0.1:1/", timeout_seconds=2)
        await add_monitor(session, name="healthy", url=base_url)

        report = await run_cycle()

        assert report.checked == 2
        assert (report.succeeded, report.failed, report.errors) == (1, 1, 0)
        results = (await session.execute(select(CheckResult))).scalars().all()
        assert len(results) == 2
