"""Lease and worker lifecycle errors."""


class ClaimLost(RuntimeError):
    """The claim token is stale, expired, or no longer owns its delivery."""


class WorkerStopping(RuntimeError):
    """A worker lifecycle refuses work after shutdown begins."""


class InvalidLeaseConfiguration(ValueError):
    """A lease duration, scan bound, or recovery limit is invalid."""
