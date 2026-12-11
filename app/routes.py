from fastapi import APIRouter, Depends, HTTPException, status
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from app.db import get_db_session
from app.schemas import (
    CallEventsListResponse,
    CallStateResponse,
    HealthResponse,
    WebhookEventRequest,
    WebhookIngestResponse,
)
from app.service import get_call_events, get_call_state, ingest_webhook_event

router = APIRouter()


@router.post(
    "/webhooks/call-status",
    response_model=WebhookIngestResponse,
    status_code=status.HTTP_200_OK,
    summary="Ingest a call status webhook event",
    tags=["webhooks"],
)
async def receive_call_status_webhook(
    payload: WebhookEventRequest,
    session: AsyncSession = Depends(get_db_session),
) -> WebhookIngestResponse:
    return await ingest_webhook_event(session, payload)


@router.get(
    "/calls/{call_id}",
    response_model=CallStateResponse,
    status_code=status.HTTP_200_OK,
    summary="Get the current authoritative state of a call",
    tags=["calls"],
)
async def fetch_call_state(
    call_id: str,
    session: AsyncSession = Depends(get_db_session),
) -> CallStateResponse:
    call = await get_call_state(session, call_id)
    if call is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Call '{call_id}' not found",
        )
    return call


@router.get(
    "/calls/{call_id}/events",
    response_model=CallEventsListResponse,
    status_code=status.HTTP_200_OK,
    summary="Get the chronological audit timeline of unique events for a call",
    tags=["calls"],
)
async def fetch_call_events(
    call_id: str,
    session: AsyncSession = Depends(get_db_session),
) -> CallEventsListResponse:
    events = await get_call_events(session, call_id)
    if events is None:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Call '{call_id}' not found",
        )
    return events


@router.get(
    "/health",
    response_model=HealthResponse,
    status_code=status.HTTP_200_OK,
    summary="Health check verifying database connectivity",
    tags=["system"],
)
async def health_check(
    session: AsyncSession = Depends(get_db_session),
) -> HealthResponse:
    try:
        await session.execute(text("SELECT 1"))
    except SQLAlchemyError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Database unavailable",
        ) from exc
    return HealthResponse(status="ok", database="connected")
