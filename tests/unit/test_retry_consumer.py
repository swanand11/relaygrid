from datetime import UTC, datetime, timedelta
from app.delivery.kafka_authority.retry import next_attempt_at

def test_retry_due_time_is_future_and_backoff_grows():
    now = datetime.now(UTC)
    first = next_attempt_at(now, 1, rng=lambda: .5)
    second = next_attempt_at(now, 2, rng=lambda: .5)
    assert first > now
    assert second > first
