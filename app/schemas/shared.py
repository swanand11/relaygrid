"""Shared producer, response, and delivery metadata schemas."""
from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.models.shared import DeliveryStatus


class ProducerEventRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    event_id: str = Field(min_length=1, max_length=255)
    event_type: str = Field(min_length=1, max_length=255)
    order_id: str = Field(min_length=1, max_length=255)
    sequence: int = Field(ge=1)
    payload: dict[str, Any]
    occurred_at: datetime | None = None

    @field_validator("occurred_at")
    @classmethod
    def timestamp_must_be_aware(cls, value: datetime | None) -> datetime | None:
        if value is not None and value.utcoffset() is None:
            raise ValueError("occurred_at must be timezone-aware")
        return value


class AcceptedEventResponse(BaseModel):
    event_id: UUID
    producer_event_id: str
    accepted_at: datetime
    delivery_ids: list[UUID]


class DeliveryRecord(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: UUID
    tenant_id: UUID
    event_id: UUID
    endpoint_id: UUID
    partition_key: str
    sequence_no: int
    status: DeliveryStatus
    attempt_count: int
    next_attempt_at: datetime | None
    created_at: datetime
    updated_at: datetime


class PartnerDeliveryMetadata(BaseModel):
    """Metadata headers/body fields shared with partner request builders."""
    delivery_id: UUID
    event_id: UUID
    event_type: str
    tenant_id: UUID
    partition_key: str
    sequence_no: int
    occurred_at: datetime
    attempt_number: int = Field(ge=1)
