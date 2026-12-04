"""Failure-management API errors."""


class ReplayNotAllowed(ValueError):
    """The requested DLQ replay is not the next safe ordered operation."""


class ResolutionNotAllowed(ValueError):
    """The requested operator resolution is not safe or lacks audit details."""
