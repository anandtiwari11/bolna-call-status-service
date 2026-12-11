import hashlib
import json
import logging
from typing import Any

from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import AsyncSession

from app.domain import CallStatus, is_terminal_status, status_rank
from app.models import Call, CallEvent
from app.schemas import (
    CallEventResponse,
    CallEventsListResponse,
    CallStateResponse,
    WebhookEventRequest,
    WebhookIngestResponse,
)

logger = logging.getLogger(__name__)

_INSERT_EVENT_SQL = text(
    """
    INSERT INTO call_events (
        event_id, call_id, status, status_rank, event_timestamp, metadata, applied, payload_hash
    )
    VALUES (
        :event_id, :call_id, :status, :status_rank, :event_timestamp,
        CAST(:metadata AS jsonb), FALSE, :payload_hash
    )
    ON CONFLICT (event_id) DO NOTHING
    RETURNING event_id
    """
)

_FETCH_CALL_BY_EVENT_ID_SQL = text(
    """
    SELECT
        c.call_id,
        c.status,
        c.last_event_id,
        c.last_event_timestamp,
        c.metadata,
        c.event_count,
        c.created_at,
        c.updated_at,
        e.payload_hash AS stored_payload_hash
    FROM calls c
    JOIN call_events e ON e.call_id = c.call_id
    WHERE e.event_id = :event_id
    """
)

# Single atomic upsert on calls(call_id).
# PostgreSQL acquires a row-level lock on the conflicting call_id row, making
# concurrent webhooks for the same call race-free.
# Ordering key: (status_rank, event_timestamp, event_id) — a strict total order
# guaranteeing that any arrival permutation converges to the exact same state.
_UPSERT_CALL_SQL = text(
    """
    INSERT INTO calls (
        call_id,
        status,
        status_rank,
        last_event_id,
        last_event_timestamp,
        metadata,
        event_count,
        created_at,
        updated_at
    )
    VALUES (
        :call_id,
        :status,
        :status_rank,
        :event_id,
        :event_timestamp,
        CAST(:metadata AS jsonb),
        1,
        now(),
        now()
    )
    ON CONFLICT (call_id) DO UPDATE SET
        status = CASE
            WHEN (EXCLUDED.status_rank, EXCLUDED.last_event_timestamp, EXCLUDED.last_event_id)
               > (calls.status_rank, calls.last_event_timestamp, calls.last_event_id)
            THEN EXCLUDED.status
            ELSE calls.status
        END,
        status_rank = CASE
            WHEN (EXCLUDED.status_rank, EXCLUDED.last_event_timestamp, EXCLUDED.last_event_id)
               > (calls.status_rank, calls.last_event_timestamp, calls.last_event_id)
            THEN EXCLUDED.status_rank
            ELSE calls.status_rank
        END,
        last_event_id = CASE
            WHEN (EXCLUDED.status_rank, EXCLUDED.last_event_timestamp, EXCLUDED.last_event_id)
               > (calls.status_rank, calls.last_event_timestamp, calls.last_event_id)
            THEN EXCLUDED.last_event_id
            ELSE calls.last_event_id
        END,
        last_event_timestamp = CASE
            WHEN (EXCLUDED.status_rank, EXCLUDED.last_event_timestamp, EXCLUDED.last_event_id)
               > (calls.status_rank, calls.last_event_timestamp, calls.last_event_id)
            THEN EXCLUDED.last_event_timestamp
            ELSE calls.last_event_timestamp
        END,
        metadata = CASE
            WHEN (EXCLUDED.status_rank, EXCLUDED.last_event_timestamp, EXCLUDED.last_event_id)
               > (calls.status_rank, calls.last_event_timestamp, calls.last_event_id)
            THEN EXCLUDED.metadata
            ELSE calls.metadata
        END,
        event_count = calls.event_count + 1,
        updated_at = now()
    RETURNING
        call_id,
        status,
        last_event_id,
        last_event_timestamp,
        metadata,
        event_count,
        created_at,
        updated_at,
        (last_event_id = :event_id) AS was_applied
    """
)

_MARK_EVENT_APPLIED_SQL = text(
    """
    UPDATE call_events
    SET applied = TRUE
    WHERE event_id = :event_id
    """
)


def _row_to_call_state(row: Any) -> CallStateResponse:
    status = CallStatus(row.status)
    return CallStateResponse(
        call_id=row.call_id,
        status=status,
        last_event_id=row.last_event_id,
        last_event_timestamp=row.last_event_timestamp,
        metadata=row.metadata,
        event_count=row.event_count,
        is_terminal=is_terminal_status(status),
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


def _payload_fingerprint(payload: WebhookEventRequest) -> str:
    """SHA-256 over the canonical JSON form of the payload.

    Timestamps are already normalised to UTC by the schema and keys are sorted,
    so two deliveries with the same content always produce the same fingerprint.
    """
    canonical = json.dumps(
        payload.model_dump(mode="json"),
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


async def ingest_webhook_event(
    session: AsyncSession, payload: WebhookEventRequest
) -> WebhookIngestResponse:
    rank = status_rank(payload.status)
    metadata_json = json.dumps(payload.metadata)
    fingerprint = _payload_fingerprint(payload)

    async with session.begin():
        inserted = await session.execute(
            _INSERT_EVENT_SQL,
            {
                "event_id": payload.event_id,
                "call_id": payload.call_id,
                "status": payload.status.value,
                "status_rank": rank,
                "event_timestamp": payload.timestamp,
                "metadata": metadata_json,
                "payload_hash": fingerprint,
            },
        )
        inserted_event_id = inserted.scalar_one_or_none()

        if inserted_event_id is None:
            existing_row = (
                await session.execute(
                    _FETCH_CALL_BY_EVENT_ID_SQL,
                    {"event_id": payload.event_id},
                )
            ).one()

            # NULL means the original row predates fingerprinting, so we cannot tell.
            conflict = (
                existing_row.stored_payload_hash is not None
                and existing_row.stored_payload_hash != fingerprint
            )
            if conflict:
                logger.warning(
                    "Conflicting redelivery: event_id=%s call_id=%s differs from stored payload; "
                    "keeping original",
                    payload.event_id,
                    existing_row.call_id,
                )
            else:
                logger.info(
                    "Duplicate webhook ignored: event_id=%s call_id=%s current_status=%s",
                    payload.event_id,
                    existing_row.call_id,
                    existing_row.status,
                )
            return WebhookIngestResponse(
                event_id=payload.event_id,
                call_id=existing_row.call_id,
                duplicate=True,
                applied=False,
                conflict=conflict,
                current_state=_row_to_call_state(existing_row),
            )

        call_row = (
            await session.execute(
                _UPSERT_CALL_SQL,
                {
                    "call_id": payload.call_id,
                    "status": payload.status.value,
                    "status_rank": rank,
                    "event_id": payload.event_id,
                    "event_timestamp": payload.timestamp,
                    "metadata": metadata_json,
                },
            )
        ).one()

        was_applied = bool(call_row.was_applied)
        if was_applied:
            await session.execute(
                _MARK_EVENT_APPLIED_SQL,
                {"event_id": payload.event_id},
            )

    logger.info(
        "Webhook processed: event_id=%s call_id=%s incoming=%s current=%s applied=%s",
        payload.event_id,
        payload.call_id,
        payload.status.value,
        call_row.status,
        was_applied,
    )

    return WebhookIngestResponse(
        event_id=payload.event_id,
        call_id=payload.call_id,
        duplicate=False,
        applied=was_applied,
        current_state=_row_to_call_state(call_row),
    )


async def get_call_state(
    session: AsyncSession, call_id: str
) -> CallStateResponse | None:
    call = await session.get(Call, call_id)
    if call is None:
        return None
    status = CallStatus(call.status)
    return CallStateResponse(
        call_id=call.call_id,
        status=status,
        last_event_id=call.last_event_id,
        last_event_timestamp=call.last_event_timestamp,
        metadata=call.metadata_,
        event_count=call.event_count,
        is_terminal=is_terminal_status(status),
        created_at=call.created_at,
        updated_at=call.updated_at,
    )


async def get_call_events(
    session: AsyncSession, call_id: str
) -> CallEventsListResponse | None:
    call = await session.get(Call, call_id)
    if call is None:
        return None

    result = await session.execute(
        select(CallEvent)
        .where(CallEvent.call_id == call_id)
        .order_by(
            CallEvent.event_timestamp.asc(),
            CallEvent.received_at.asc(),
            CallEvent.event_id.asc(),
        )
    )
    events = result.scalars().all()

    return CallEventsListResponse(
        call_id=call.call_id,
        current_status=CallStatus(call.status),
        total_events=len(events),
        events=[
            CallEventResponse(
                event_id=ev.event_id,
                call_id=ev.call_id,
                status=CallStatus(ev.status),
                timestamp=ev.event_timestamp,
                metadata=ev.metadata_,
                applied=ev.applied,
                received_at=ev.received_at,
            )
            for ev in events
        ],
    )
