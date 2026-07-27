"""Check evaluation: turning a raw probe outcome into pass/fail.

Deliberately pure and free of I/O, database access, and configuration lookups.
This is the rule that decides whether a monitor is up, so it is the part most
worth testing exhaustively and the part that must be readable at a glance.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class ProbeOutcome:
    """What actually happened on the wire. No policy applied yet.

    A transport-level failure (DNS, refused connection, timeout, TLS handshake)
    leaves status_code as None and puts the reason in error. A completed
    request leaves error as None even if the status code is unwanted, because
    "the server answered 500" is a policy failure, not a transport failure.
    """

    status_code: int | None = None
    response_time_ms: int | None = None
    error: str | None = None
    tls_days_remaining: int | None = None


@dataclass(frozen=True)
class CheckEvaluation:
    success: bool
    error: str | None


def evaluate(outcome: ProbeOutcome, expected_status_code: int) -> CheckEvaluation:
    """Decide whether a probe outcome counts as a successful check.

    A check fails if the request errored, timed out, or returned a status code
    other than the expected one. Transport errors are reported ahead of status
    mismatches because a transport error means there is no status code to
    discuss.
    """
    if outcome.error is not None:
        return CheckEvaluation(success=False, error=outcome.error)

    if outcome.status_code is None:
        # No error and no status code is a bug in the probe, not a monitor
        # failure. Fail the check rather than silently recording a success.
        return CheckEvaluation(
            success=False, error="probe returned neither a status code nor an error"
        )

    if outcome.status_code != expected_status_code:
        return CheckEvaluation(
            success=False,
            error=f"expected status {expected_status_code}, got {outcome.status_code}",
        )

    return CheckEvaluation(success=True, error=None)


def tls_expiring_soon(tls_days_remaining: int | None, warning_days: int) -> bool:
    """True if a certificate is close enough to expiry to warrant an incident.

    None means the probe could not read a certificate — a plain-HTTP monitor,
    or a handshake that never completed. Absence of data is not evidence of a
    problem, so it is not treated as one; a failed handshake surfaces as a
    failed check instead.
    """
    if tls_days_remaining is None:
        return False
    return tls_days_remaining < warning_days
