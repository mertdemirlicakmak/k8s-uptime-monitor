"""Webhook delivery, against a real HTTP server rather than a mocked client.

What matters here is the contract with the outside world: the payload shape,
and the guarantee that a broken webhook can never break a monitoring cycle.
"""

import json
import threading
from datetime import UTC, datetime
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pytest

from app.alerting import EVENT_OPENED, EVENT_RESOLVED, AlertEvent, send_all, send_incident_alert
from app.config import get_settings

RECEIVED: list[dict] = []


class _Handler(BaseHTTPRequestHandler):
    status_code = 200

    def do_POST(self):  # noqa: N802 - name fixed by BaseHTTPRequestHandler
        length = int(self.headers.get("Content-Length", 0))
        RECEIVED.append(json.loads(self.rfile.read(length)))
        self.send_response(type(self).status_code)
        self.end_headers()

    def log_message(self, *args):
        pass


@pytest.fixture
def webhook(monkeypatch) -> str:
    RECEIVED.clear()
    _Handler.status_code = 200
    server = ThreadingHTTPServer(("127.0.0.1", 0), _Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    host, port = server.server_address[:2]
    url = f"http://{host}:{port}/hook"

    monkeypatch.setenv("UPTIME_ALERT_WEBHOOK_URL", url)
    monkeypatch.setenv("UPTIME_DATABASE_URL", "postgresql+asyncpg://u:p@localhost/db")
    get_settings.cache_clear()

    yield url

    server.shutdown()
    server.server_close()


def opened_event(**overrides) -> AlertEvent:
    defaults = {
        "event": EVENT_OPENED,
        "incident_id": 7,
        "incident_kind": "http",
        "monitor_id": 3,
        "monitor_name": "example",
        "monitor_url": "https://example.com",
        "cause": "3 consecutive failed checks: connection refused",
        "started_at": datetime(2026, 1, 1, 12, 0, tzinfo=UTC),
        "resolved_at": None,
    }
    return AlertEvent(**(defaults | overrides))


class TestPayload:
    async def test_open_event_payload_shape(self, webhook):
        assert await send_incident_alert(opened_event()) is True

        assert len(RECEIVED) == 1
        body = RECEIVED[0]
        assert body["event"] == "incident.opened"
        assert body["monitor"] == {
            "id": 3,
            "name": "example",
            "url": "https://example.com",
        }
        assert body["incident"]["id"] == 7
        assert body["incident"]["kind"] == "http"
        assert body["incident"]["cause"].startswith("3 consecutive failed checks")
        assert body["incident"]["started_at"] == "2026-01-01T12:00:00+00:00"
        assert body["incident"]["resolved_at"] is None

    async def test_resolved_event_carries_the_resolution_time(self, webhook):
        event = opened_event(
            event=EVENT_RESOLVED,
            resolved_at=datetime(2026, 1, 1, 12, 30, tzinfo=UTC),
        )
        await send_incident_alert(event)

        body = RECEIVED[0]
        assert body["event"] == "incident.resolved"
        assert body["incident"]["resolved_at"] == "2026-01-01T12:30:00+00:00"

    async def test_tls_events_are_distinguishable_by_kind(self, webhook):
        await send_incident_alert(
            opened_event(incident_kind="tls_expiry", cause="TLS certificate expires in 3 days")
        )
        assert RECEIVED[0]["incident"]["kind"] == "tls_expiry"

    async def test_batches_deliver_in_order(self, webhook):
        await send_all([opened_event(incident_id=1), opened_event(incident_id=2)])
        assert [b["incident"]["id"] for b in RECEIVED] == [1, 2]


class TestFailureIsContained:
    async def test_a_rejecting_webhook_does_not_raise(self, webhook):
        _Handler.status_code = 500
        assert await send_incident_alert(opened_event()) is False

    async def test_an_unreachable_webhook_does_not_raise(self, monkeypatch):
        # Port 1 on loopback: nothing is listening.
        monkeypatch.setenv("UPTIME_ALERT_WEBHOOK_URL", "http://127.0.0.1:1/hook")
        monkeypatch.setenv("UPTIME_DATABASE_URL", "postgresql+asyncpg://u:p@localhost/db")
        get_settings.cache_clear()

        assert await send_incident_alert(opened_event()) is False

    async def test_no_configured_webhook_is_a_silent_no_op(self, monkeypatch):
        monkeypatch.delenv("UPTIME_ALERT_WEBHOOK_URL", raising=False)
        monkeypatch.setenv("UPTIME_DATABASE_URL", "postgresql+asyncpg://u:p@localhost/db")
        get_settings.cache_clear()

        assert await send_incident_alert(opened_event()) is False

    async def test_a_failing_webhook_does_not_stop_the_rest_of_the_batch(self, webhook):
        """send_all must attempt every event even if one is rejected."""
        _Handler.status_code = 500
        await send_all([opened_event(incident_id=1), opened_event(incident_id=2)])
        assert [b["incident"]["id"] for b in RECEIVED] == [1, 2]
