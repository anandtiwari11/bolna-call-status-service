from datetime import UTC, datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, field_validator

from app.domain import CallStatus


class WebhookEventRequest(BaseModel):
    event_id: str = Field(..., min_length=1, max_length=128)
    call_id: str = Field(..., min_length=1, max_length=128)
    status: CallStatus
    timestamp: datetime
    metadata: dict[str, Any] = Field(default_factory=dict)

    @field_validator("event_id", "call_id")
    @classmethod
    def validate_non_blank_id(cls, value: str) -> str:
        stripped = value.strip()
        if not stripped:
            raise ValueError("must not be blank")
        return stripped

    @field_validator("timestamp")
    @classmethod
    def validate_timezone_aware(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("timestamp must include timezone information (e.g. 'Z' or '+00:00')")
        return value.astimezone(UTC)


class CallStateResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    call_id: str
    status: CallStatus
    last_event_id: str
    last_event_timestamp: datetime
    metadata: dict[str, Any]
    event_count: int
    is_terminal: bool
    created_at: datetime
    updated_at: datetime


class WebhookIngestResponse(BaseModel):
    event_id: str
    call_id: str
    duplicate: bool
    applied: bool
    # True when a redelivery of an existing event_id carried a different payload.
    # The original event is kept; the new payload is discarded and logged.
    conflict: bool = False
    current_state: CallStateResponse


class CallEventResponse(BaseModel):
    event_id: str
    call_id: str
    status: CallStatus
    timestamp: datetime
    metadata: dict[str, Any]
    applied: bool
    received_at: datetime


class CallEventsListResponse(BaseModel):
    call_id: str
    current_status: CallStatus
    total_events: int
    events: list[CallEventResponse]


class HealthResponse(BaseModel):
    status: str
    database: str
