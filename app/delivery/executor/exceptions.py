"""Typed failures for outbound delivery execution."""


class ExecutorConfigurationError(ValueError):
    """Raised for invalid executor settings or key-encryption configuration."""


class SigningConfigurationError(ValueError):
    """Raised when signing keys cannot safely be loaded or used."""


class EndpointPolicyError(ValueError):
    """Raised when an endpoint URL violates the outbound network policy."""


class RequestSerializationError(ValueError):
    """Raised when an event cannot be represented by the signed JSON contract."""
