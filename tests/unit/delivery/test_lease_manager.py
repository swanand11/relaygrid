import pytest

from app.delivery.leases.exceptions import InvalidLeaseConfiguration
from app.delivery.leases.manager import LeaseManager
from app.delivery.leases.lifecycle import WorkerLifecycle


@pytest.mark.parametrize(
    "kwargs",
    [
        {"lease_seconds": 0},
        {"lease_seconds": -1},
        {"max_candidate_scan": 0},
        {"recovery_batch_size": 0},
    ],
)
def test_invalid_lease_configuration_is_rejected(kwargs):
    with pytest.raises(InvalidLeaseConfiguration):
        LeaseManager(lambda: None, **kwargs)


def test_worker_identity_is_required_and_bounded():
    with pytest.raises(InvalidLeaseConfiguration):
        LeaseManager._validate_worker_id("")
    with pytest.raises(InvalidLeaseConfiguration):
        LeaseManager._validate_worker_id("w" * 201)
    LeaseManager._validate_worker_id("worker-stable")


def test_shutdown_report_is_immutable_value():
    from app.delivery.leases.lifecycle import ShutdownReport

    report = ShutdownReport(released_unstarted=(), unfinished_started=())
    assert report.released_unstarted == ()
    assert report.unfinished_started == ()
