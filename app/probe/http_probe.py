"""The network side of a check: one HTTP request, plus certificate expiry.

Everything here is bounded by two timeouts. httpx enforces the monitor's own
timeout across connect/read/write; an asyncio deadline at a multiple of it acts
as a backstop for anything httpx does not cover, so a single hung monitor can
never stall a cycle.
"""

import asyncio
import ssl
import time
from datetime import UTC, datetime
from urllib.parse import urlsplit

import httpx

from app.config import get_settings
from app.logging import get_logger
from app.probe.evaluation import ProbeOutcome

log = get_logger(__name__)

USER_AGENT = "uptime-monitor/0.1 (+https://github.com/self-hosted/uptime-monitor)"


async def probe(url: str, timeout_seconds: int) -> ProbeOutcome:
    """Issue one GET and return what happened. Never raises."""
    settings = get_settings()
    hard_deadline = timeout_seconds * settings.probe_hard_timeout_multiplier

    started = time.perf_counter()
    try:
        async with asyncio.timeout(hard_deadline):
            async with httpx.AsyncClient(
                timeout=httpx.Timeout(timeout_seconds),
                # Not following redirects: expected_status_code is a statement
                # about this URL. A monitor that should follow a redirect can
                # say so by expecting 200 from the final URL instead.
                follow_redirects=False,
                headers={"User-Agent": USER_AGENT},
            ) as client:
                response = await client.get(url)
            elapsed_ms = _elapsed_ms(started)

            outcome = ProbeOutcome(
                status_code=response.status_code,
                response_time_ms=elapsed_ms,
                error=None,
            )

    except TimeoutError:
        # Raised by the asyncio backstop, not by httpx.
        return ProbeOutcome(
            response_time_ms=_elapsed_ms(started),
            error=f"probe exceeded hard deadline of {hard_deadline:.1f}s",
        )
    except httpx.TimeoutException as exc:
        return ProbeOutcome(
            response_time_ms=_elapsed_ms(started),
            error=f"timeout after {timeout_seconds}s: {_describe(exc)}",
        )
    except httpx.HTTPError as exc:
        return ProbeOutcome(response_time_ms=_elapsed_ms(started), error=_describe(exc))
    except Exception as exc:  # noqa: BLE001 - a probe must never take down a cycle
        log.warning("probe_unexpected_error", url=url, error=str(exc))
        return ProbeOutcome(response_time_ms=_elapsed_ms(started), error=_describe(exc))

    # Certificate expiry is collected separately from the request. See
    # DECISIONS.md: it costs an extra handshake but keeps the probe path
    # independent of httpx connection-pool internals.
    tls_days = await _tls_days_remaining(url, timeout_seconds)
    return ProbeOutcome(
        status_code=outcome.status_code,
        response_time_ms=outcome.response_time_ms,
        error=None,
        tls_days_remaining=tls_days,
    )


async def _tls_days_remaining(url: str, timeout_seconds: int) -> int | None:
    """Days until the leaf certificate expires, or None if not applicable.

    Returns None for plain HTTP and whenever a verifying handshake does not
    complete. An expired or otherwise invalid certificate therefore reports
    None here and fails the HTTP check instead, which is where the operator
    would want to see it.
    """
    parts = urlsplit(url)
    if parts.scheme != "https" or not parts.hostname:
        return None

    host = parts.hostname
    port = parts.port or 443
    context = ssl.create_default_context()

    try:
        async with asyncio.timeout(timeout_seconds):
            reader, writer = await asyncio.open_connection(
                host=host, port=port, ssl=context, server_hostname=host
            )
    except Exception as exc:  # noqa: BLE001 - absence of data, not a check failure
        log.debug("tls_probe_failed", url=url, error=str(exc))
        return None

    try:
        ssl_object = writer.get_extra_info("ssl_object")
        if ssl_object is None:
            return None
        cert = ssl_object.getpeercert()
        if not cert or "notAfter" not in cert:
            return None
        not_after = datetime.strptime(cert["notAfter"], "%b %d %H:%M:%S %Y %Z").replace(tzinfo=UTC)
        delta = not_after - datetime.now(UTC)
        # Whole days remaining, rounded down: 0 means "expires within 24 hours".
        return delta.days
    except Exception as exc:  # noqa: BLE001
        log.debug("tls_parse_failed", url=url, error=str(exc))
        return None
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except Exception:  # noqa: BLE001 - closing a broken socket is not news
            pass


def _elapsed_ms(started: float) -> int:
    return int((time.perf_counter() - started) * 1000)


def _describe(exc: Exception) -> str:
    """A short, stable, human-readable description of an exception.

    str(exc) is empty for several httpx errors, which would store a blank
    error column and make an incident cause useless.
    """
    detail = str(exc).strip()
    return f"{type(exc).__name__}: {detail}" if detail else type(exc).__name__
