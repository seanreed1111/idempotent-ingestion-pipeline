"""URLs to fetch from EDGAR. The hash is unknown until the bytes arrive.

Revision ID: 0005
Revises: 0004
Create Date: 2026-12-19
"""

from alembic import op

revision = "0005"
down_revision = "0004"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE fetch_requests (
          url        text PRIMARY KEY,
          status     text NOT NULL
                     CHECK (status IN ('pending', 'running', 'done', 'failed', 'dead')),
          sha256     char(64) REFERENCES documents,
          attempts   int NOT NULL DEFAULT 0,
          started_at timestamptz,
          last_error text
        )
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE fetch_requests")
