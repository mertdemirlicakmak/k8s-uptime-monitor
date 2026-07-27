"""Alert delivery.

One module, one public function. A second channel (Slack, PagerDuty, email)
is added by extending the dispatch inside `send_incident_alert` — the probe and
incident logic never learn that channels exist, they only produce AlertEvents.

Delivery is best-effort by design: an unreachable webhook must not fail a
monitoring cycle or roll back a recorded incident. Failures are logged loudly
and dropped. There is no retry queue; see DECISIONS.md.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Literal

import httpx

from app.config import get_settings
from app.logging import get_logger

log = get_logger(__name__)

EVENT_OPENED = "incident.opened"
EVENT_RESOLVED = "incident.resolved"

_warned_no_webhook = False


@dataclass(frozen=True)
class AlertEvent:
    """A plain snapshot, not an ORM object.

    Alerts are sent after the database transaction commits, so the event must
    not depend on a live session or on rows that may have been expired.
    """

    event: Literal["incident.opened", "incident.resolved"]
    incident_id: int
    incident_kind: str
    monitor_id: int
    monitor_name: str
    monitor_url: str
    cause: str
    started_at: datetime
    resolved_at: datetime | None = None


def _payload(event: AlertEvent) -> dict:
    """Provider-neutral envelope.

    Nothing here is shaped for a particular vendor: a Slack or Discord adapter
    would render this dict into its own format inside this module.
    """
    return {
        "event": event.event,
        "monitor": {
            "id": event.monitor_id,
            "name": event.monitor_name,
            "url": event.monitor_url,
        },
        "incident": {
            "id": event.incident_id,
            "kind": event.incident_kind,
            "cause": event.cause,
            "started_at": event.started_at.isoformat(),
            "resolved_at": event.resolved_at.isoformat() if event.resolved_at else None,
        },
    }


async def send_incident_alert(event: AlertEvent) -> bool:
    """Deliver one incident alert. Returns True if delivered. Never raises."""
    global _warned_no_webhook
    settings = get_settings()

    if not settings.alert_webhook_url:
        if not _warned_no_webhook:
            log.info("alerting_disabled", reason="UPTIME_ALERT_WEBHOOK_URL is not set")
            _warned_no_webhook = True
        return False

    try:
        async with httpx.AsyncClient(
            timeout=httpx.Timeout(settings.alert_webhook_timeout_seconds)
        ) as client:
            response = await client.post(settings.alert_webhook_url, json=_payload(event))
        if response.status_code >= 400:
            log.warning(
                "alert_delivery_rejected",
                alert_event=event.event,
                incident_id=event.incident_id,
                status_code=response.status_code,
            )
            return False
        log.info(
            "alert_delivered",
            alert_event=event.event,
            incident_id=event.incident_id,
            monitor=event.monitor_name,
            status_code=response.status_code,
        )
        return True
    except Exception as exc:  # noqa: BLE001 - alerting must never break a cycle
        log.warning(
            "alert_delivery_failed",
            alert_event=event.event,
            incident_id=event.incident_id,
            monitor=event.monitor_name,
            error=str(exc),
            error_type=type(exc).__name__,
        )
        return False


async def send_all(events: list[AlertEvent]) -> None:
    """Deliver a batch sequentially. Sequential because alert volume is tiny
    and ordered delivery makes a webhook receiver's log readable."""
    for event in events:
        await send_incident_alert(event)
