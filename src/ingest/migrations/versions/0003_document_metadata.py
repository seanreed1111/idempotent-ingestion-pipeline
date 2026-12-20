"""Metadata per document and metadata lineage.

Revision ID: 0003
Revises: 0002
Create Date: 2026-12-19
"""

from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE document_metadata (
          sha256     char(64) NOT NULL REFERENCES documents,
          lineage    text NOT NULL,        -- lineage_upto('metadata')
          fields     jsonb NOT NULL,       -- validated by the FilingMetadata Pydantic model
          extractor  text NOT NULL,        -- 'rules' or 'ollama:<model>'
          confidence real,                 -- None for rules: they match or they don't
          PRIMARY KEY (sha256, lineage)
        )
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE document_metadata")
