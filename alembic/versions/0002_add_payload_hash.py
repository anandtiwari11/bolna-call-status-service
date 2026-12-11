"""add payload_hash to call_events for conflicting-duplicate detection

Revision ID: 0002_add_payload_hash
Revises: 0001_initial
Create Date: 2026-12-11 00:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "0002_add_payload_hash"
down_revision: str | None = "0001_initial"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    # Nullable on purpose: rows written before this migration have no stored fingerprint,
    # so they cannot be compared and are treated as non-conflicting duplicates.
    op.add_column("call_events", sa.Column("payload_hash", sa.Text(), nullable=True))


def downgrade() -> None:
    op.drop_column("call_events", "payload_hash")
