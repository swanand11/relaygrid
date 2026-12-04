"""Add durable outbox claim leases."""
from alembic import op
import sqlalchemy as sa
from sqlalchemy.dialects import postgresql

revision = "20261204_01"
down_revision = None  # 001_shared_foundation.sql is the baseline
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("outbox", sa.Column("claim_token", postgresql.UUID(as_uuid=True), nullable=True))
    op.add_column("outbox", sa.Column("claim_expires_at", sa.DateTime(timezone=True), nullable=True))
    op.create_index("ix_outbox_unpublished_claim", "outbox", ["created_at", "claim_expires_at"],
                    postgresql_where=sa.text("published_at IS NULL"))


def downgrade():
    op.drop_index("ix_outbox_unpublished_claim", table_name="outbox")
    op.drop_column("outbox", "claim_expires_at")
    op.drop_column("outbox", "claim_token")
