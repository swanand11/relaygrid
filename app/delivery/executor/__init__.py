"""HTTP delivery execution and partner request signing."""

from app.delivery.executor.exceptions import (
    EndpointPolicyError,
    ExecutorConfigurationError,
    RequestSerializationError,
    SigningConfigurationError,
)
from app.delivery.executor.executor import (
    ExecutionOutcome,
    ExecutorMetrics,
    HttpDeliveryExecutor,
    OutcomeCategory,
)
from app.delivery.executor.signing import (
    AesGcmSecretDecryptor,
    SecretDecryptor,
    canonical_signing_input,
    serialize_delivery_envelope,
    sign_request,
    verify_signature,
)
from app.delivery.executor.transport import EndpointUrlPolicy, PinnedAddressRegistry

__all__ = [
    "AesGcmSecretDecryptor",
    "EndpointPolicyError",
    "EndpointUrlPolicy",
    "ExecutionOutcome",
    "ExecutorConfigurationError",
    "ExecutorMetrics",
    "HttpDeliveryExecutor",
    "OutcomeCategory",
    "PinnedAddressRegistry",
    "RequestSerializationError",
    "SecretDecryptor",
    "SigningConfigurationError",
    "canonical_signing_input",
    "serialize_delivery_envelope",
    "sign_request",
    "verify_signature",
]
