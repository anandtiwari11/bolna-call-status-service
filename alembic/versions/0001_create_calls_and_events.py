"""create calls and call_events tables

Revision ID: 0001_initial
Revises:
Create Date: 2026-12-11 00:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "0001_initial"
down_revision: str | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

VALID_STATUSES = "('initiated', 'ringing', 'in-progress', 'completed', 'failed')"


def upgrade() -> None:
    op.create_table(
        "call_events",
        sa.Column("event_id", sa.Text(), nullable=False),
        sa.Column("call_id", sa.Text(), nullable=False),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("status_rank", sa.SmallInteger(), nullable=False),
        sa.Column("event_timestamp", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "metadata",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column(
            "applied",
            sa.Boolean(),
            nullable=False,
            server_default=sa.text("false"),
        ),
        sa.Column(
            "received_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(f"status IN {VALID_STATUSES}", name="ck_call_events_status"),
        sa.CheckConstraint("status_rank BETWEEN 1 AND 4", name="ck_call_events_status_rank"),
        sa.PrimaryKeyConstraint("event_id"),
    )
    op.create_index(
        "ix_call_events_call_id_timeline",
        "call_events",
        ["call_id", "event_timestamp", "received_at"],
        unique=False,
    )

    op.create_table(
        "calls",
        sa.Column("call_id", sa.Text(), nullable=False),
        sa.Column("status", sa.Text(), nullable=False),
        sa.Column("status_rank", sa.SmallInteger(), nullable=False),
        sa.Column("last_event_id", sa.Text(), nullable=False),
        sa.Column("last_event_timestamp", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "metadata",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
        sa.Column(
            "event_count",
            sa.Integer(),
            nullable=False,
            server_default=sa.text("1"),
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.text("now()"),
        ),
        sa.CheckConstraint(f"status IN {VALID_STATUSES}", name="ck_calls_status"),
        sa.CheckConstraint("status_rank BETWEEN 1 AND 4", name="ck_calls_status_rank"),
        sa.ForeignKeyConstraint(
            ["last_event_id"],
            ["call_events.event_id"],
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("call_id"),
    )


def downgrade() -> None:
    op.drop_table("calls")
    op.drop_index("ix_call_events_call_id_timeline", table_name="call_events")
    op.drop_table("call_events")
