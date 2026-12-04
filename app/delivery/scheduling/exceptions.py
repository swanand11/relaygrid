"""Errors raised for invalid tenant scheduler configuration."""


class InvalidSchedulerConfiguration(ValueError):
    """Raised when a scheduler option or persisted tenant weight is invalid."""
