"""dlq_jobs inspection schema

Revision ID: 002
Revises: 001
Create Date: 2026-05-31
"""

from typing import Sequence, Union

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision: str = "002"
down_revision: Union[str, None] = "001"
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    op.drop_index("ix_dlq_jobs_failed_at", table_name="dlq_jobs")
    op.add_column("dlq_jobs", sa.Column("job_type", sa.String(), nullable=True))
    op.add_column(
        "dlq_jobs",
        sa.Column("payload", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
    )
    op.alter_column("dlq_jobs", "failure_reason", new_column_name="error_message")
    op.alter_column("dlq_jobs", "failed_at", new_column_name="created_at")
    op.drop_column("dlq_jobs", "resolved_at")
    op.drop_column("dlq_jobs", "resolved_by")
    op.execute(
        "UPDATE dlq_jobs SET job_type = '', payload = '{}'::jsonb "
        "WHERE job_type IS NULL OR payload IS NULL"
    )
    op.alter_column("dlq_jobs", "job_type", nullable=False)
    op.alter_column("dlq_jobs", "payload", nullable=False)
    op.create_index(
        "ix_dlq_jobs_created_at", "dlq_jobs", ["created_at"], unique=False
    )


def downgrade() -> None:
    op.drop_index("ix_dlq_jobs_created_at", table_name="dlq_jobs")
    op.add_column("dlq_jobs", sa.Column("resolved_by", sa.String(), nullable=True))
    op.add_column(
        "dlq_jobs",
        sa.Column("resolved_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.alter_column("dlq_jobs", "created_at", new_column_name="failed_at")
    op.alter_column("dlq_jobs", "error_message", new_column_name="failure_reason")
    op.drop_column("dlq_jobs", "payload")
    op.drop_column("dlq_jobs", "job_type")
    op.create_index(
        "ix_dlq_jobs_failed_at", "dlq_jobs", ["failed_at"], unique=False
    )
