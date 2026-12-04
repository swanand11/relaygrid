from __future__ import annotations

from datetime import UTC, datetime

import pytest
from prometheus_client import CollectorRegistry, generate_latest

from app.delivery.failures import PrometheusFailureMetrics, RetryPolicy


def test_full_jitter_bounds_and_exponential_cap():
    policy = RetryPolicy(1000, 5000, 8, random_value=lambda: 0.75)
    assert policy.delay_seconds(1) == 0.75
    assert policy.delay_seconds(2) == 1.5
    assert policy.delay_seconds(10) == 3.75
    assert RetryPolicy(1000, 5000, 8, random_value=lambda: 1.0).delay_seconds(10) == 5
    assert RetryPolicy(1000, 5000, 8, random_value=lambda: -4).delay_seconds(2) == 0


def test_retry_policy_rejects_invalid_numbers_and_naive_clock():
    with pytest.raises(ValueError):
        RetryPolicy(0, 1000, 3)
    with pytest.raises(ValueError):
        RetryPolicy(1000, 999, 3)
    with pytest.raises(ValueError):
        RetryPolicy(1000, 2000, 0)
    with pytest.raises(ValueError):
        RetryPolicy(1000, 2000, 3).next_attempt_at(datetime.now(), 1)


def test_retry_after_delta_seconds_and_http_date_are_bounded():
    now = datetime(2026, 12, 4, 12, 0, tzinfo=UTC)
    policy = RetryPolicy(100, 1000, 4)
    assert policy.retry_after_seconds("12", now=now, maximum_seconds=10) == 10
    assert policy.retry_after_seconds("3.5", now=now, maximum_seconds=10) == 3.5
    assert policy.retry_after_seconds("Fri, 04 Dec 2026 12:00:07 GMT", now=now, maximum_seconds=10) == 7
    assert policy.retry_after_seconds("Fri, 04 Dec 2026 11:59:00 GMT", now=now, maximum_seconds=10) is None


@pytest.mark.parametrize("value", [None, "", "abc", "-10", "nan", "Wed, 99 Dec 2026 12:00:00 GMT"])
def test_retry_after_malformed_values_are_ignored(value):
    now = datetime(2026, 12, 4, 12, 0, tzinfo=UTC)
    assert RetryPolicy(100, 1000, 4).retry_after_seconds(
        value, now=now, maximum_seconds=10
    ) is None


def test_prometheus_adapter_exports_only_bounded_policy_labels():
    registry = CollectorRegistry()
    metrics = PrometheusFailureMetrics(registry)
    metrics.record("retry_scheduled", outcome="http_5xx")
    metrics.record("retry_scheduling_delay_seconds", value=0.25, outcome="http_5xx")
    rendered = generate_latest(registry).decode()
    assert 'metric="retry_scheduled",outcome="http_5xx"' in rendered
    assert 'metric="retry_scheduling_delay_seconds",outcome="http_5xx"' in rendered
    assert "delivery_id" not in rendered
    assert "tenant_id" not in rendered
