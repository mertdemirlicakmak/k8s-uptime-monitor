"""Check evaluation rules. Pure functions, no database needed."""

import pytest

from app.probe.evaluation import ProbeOutcome, evaluate, tls_expiring_soon


class TestEvaluate:
    def test_expected_status_is_a_success(self):
        result = evaluate(ProbeOutcome(status_code=200, response_time_ms=12), 200)
        assert result.success is True
        assert result.error is None

    def test_unexpected_status_is_a_failure_and_says_both_codes(self):
        result = evaluate(ProbeOutcome(status_code=500, response_time_ms=12), 200)
        assert result.success is False
        assert result.error == "expected status 200, got 500"

    def test_non_200_expectation_is_honoured(self):
        """A monitor may legitimately expect a redirect or a 401."""
        assert evaluate(ProbeOutcome(status_code=301), 301).success is True
        assert evaluate(ProbeOutcome(status_code=200), 301).success is False

    def test_transport_error_is_a_failure_and_keeps_the_reason(self):
        result = evaluate(ProbeOutcome(error="ConnectError: name resolution failed"), 200)
        assert result.success is False
        assert result.error == "ConnectError: name resolution failed"

    def test_transport_error_wins_over_status_code(self):
        """If the probe reported an error, that is the story, not the status."""
        result = evaluate(ProbeOutcome(status_code=200, error="timeout after 5s"), 200)
        assert result.success is False
        assert result.error == "timeout after 5s"

    def test_missing_status_and_missing_error_fails_closed(self):
        """A probe bug must not be recorded as a healthy check."""
        result = evaluate(ProbeOutcome(), 200)
        assert result.success is False
        assert "neither" in result.error

    def test_tls_data_does_not_affect_http_success(self):
        """Certificate expiry is a separate incident kind, not a check failure."""
        result = evaluate(ProbeOutcome(status_code=200, tls_days_remaining=1), 200)
        assert result.success is True


class TestTlsExpiringSoon:
    @pytest.mark.parametrize("days", [0, 1, 13])
    def test_below_threshold_is_expiring_soon(self, days):
        assert tls_expiring_soon(days, 14) is True

    @pytest.mark.parametrize("days", [14, 15, 90])
    def test_at_or_above_threshold_is_not(self, days):
        """The threshold is exclusive: exactly 14 days is not yet an incident."""
        assert tls_expiring_soon(days, 14) is False

    def test_missing_certificate_data_is_not_an_incident(self):
        """Plain HTTP, or a handshake that never completed. Absence of data is
        not evidence of a problem."""
        assert tls_expiring_soon(None, 14) is False

    def test_already_expired_certificate_is_expiring_soon(self):
        assert tls_expiring_soon(-3, 14) is True

    def test_threshold_is_configurable(self):
        assert tls_expiring_soon(20, 30) is True
        assert tls_expiring_soon(20, 14) is False
