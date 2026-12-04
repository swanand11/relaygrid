from datetime import datetime, timezone
from uuid import uuid4

import pytest

from app.delivery.eligibility.exceptions import InvalidEligibilityArgument
from app.delivery.eligibility.queries import (
    eligible_deliveries_by_tenant_statement,
    eligible_delivery_statement,
    validate_aware_datetime,
)


def test_eligibility_query_requires_timezone_aware_now():
    with pytest.raises(InvalidEligibilityArgument):
        eligible_delivery_statement(now=datetime(2026, 1, 1))


def test_tenant_candidate_cap_must_be_positive_or_none():
    with pytest.raises(InvalidEligibilityArgument):
        eligible_deliveries_by_tenant_statement(
            now=datetime.now(timezone.utc), per_tenant_limit=0
        )


def test_query_builders_accept_tenant_filter_and_unbounded_limit():
    tenant_id = uuid4()
    now = datetime.now(timezone.utc)
    assert eligible_delivery_statement(now=now, tenant_id=tenant_id) is not None
    assert eligible_deliveries_by_tenant_statement(
        now=now, tenant_id=tenant_id, per_tenant_limit=None
    ) is not None


def test_naive_timestamp_validation():
    with pytest.raises(InvalidEligibilityArgument):
        validate_aware_datetime(datetime(2026, 1, 1))
