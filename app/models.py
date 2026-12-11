from datetime import datetime
from typing import Any

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    SmallInteger,
    Text,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

VALID_STATUSES_SQL = "('initiated', 'ringing', 'in-progress', 'completed', 'failed')"


class Base(DeclarativeBase):
    pass


class CallEvent(Base):
    """Append-only audit log of every unique webhook event received."""

    __tablename__ = "call_events"

    event_id: Mapped[str] = mapped_column(Text, primary_key=True)
    call_id: Mapped[str] = mapped_column(Text, nullable=False)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    status_rank: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    event_timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    metadata_: Mapped[dict[str, Any]] = mapped_column(
        "metadata", JSONB, nullable=False, server_default="{}"
    )
    applied: Mapped[bool] = mapped_column(
        Boolean, nullable=False, server_default="false"
    )
    # SHA-256 of the canonical payload. NULL only for rows created before migration 0002.
    payload_hash: Mapped[str | None] = mapped_column(Text, nullable=True)
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    __table_args__ = (
        CheckConstraint(f"status IN {VALID_STATUSES_SQL}", name="ck_call_events_status"),
        CheckConstraint("status_rank BETWEEN 1 AND 4", name="ck_call_events_status_rank"),
        Index(
            "ix_call_events_call_id_timeline",
            "call_id",
            "event_timestamp",
            "received_at",
        ),
    )


class Call(Base):
    """Materialized current authoritative state of a call (O(1) PK reads)."""

    __tablename__ = "calls"

    call_id: Mapped[str] = mapped_column(Text, primary_key=True)
    status: Mapped[str] = mapped_column(Text, nullable=False)
    status_rank: Mapped[int] = mapped_column(SmallInteger, nullable=False)
    last_event_id: Mapped[str] = mapped_column(
        Text, ForeignKey("call_events.event_id", ondelete="RESTRICT"), nullable=False
    )
    last_event_timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    metadata_: Mapped[dict[str, Any]] = mapped_column(
        "metadata", JSONB, nullable=False, server_default="{}"
    )
    event_count: Mapped[int] = mapped_column(
        Integer, nullable=False, server_default="1"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    __table_args__ = (
        CheckConstraint(f"status IN {VALID_STATUSES_SQL}", name="ck_calls_status"),
        CheckConstraint("status_rank BETWEEN 1 AND 4", name="ck_calls_status_rank"),
    )
