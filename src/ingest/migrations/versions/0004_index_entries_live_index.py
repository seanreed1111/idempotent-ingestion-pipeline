"""Staged embeddings per generation, and the live_index view that search reads.

Revision ID: 0004
Revises: 0003
Create Date: 2026-12-19
"""

from alembic import op

revision = "0004"
down_revision = "0003"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # Staged embeddings. Invisible to search until their generation is active.
    op.execute(
        """
        CREATE TABLE index_entries (
          generation_id bigint   NOT NULL REFERENCES generations ON DELETE CASCADE,
          chunk_id      char(64) NOT NULL REFERENCES chunks,
          embedding     vector(1024) NOT NULL,
          metadata      jsonb NOT NULL,
          PRIMARY KEY (generation_id, chunk_id)
        )
        """
    )
    # The ONLY thing search reads. generation_id is exposed so tests can prove that
    # a reader always sees exactly one complete generation per document.
    op.execute(
        """
        CREATE VIEW live_index AS
        SELECT d.sha256, e.generation_id, e.chunk_id, e.embedding, e.metadata,
               c.text, c.page_start, c.page_end
          FROM documents d
          JOIN index_entries e ON e.generation_id = d.active_generation_id
          JOIN chunks c        ON c.chunk_id = e.chunk_id
        """
    )


def downgrade() -> None:
    op.execute("DROP VIEW live_index")
    op.execute("DROP TABLE index_entries")
