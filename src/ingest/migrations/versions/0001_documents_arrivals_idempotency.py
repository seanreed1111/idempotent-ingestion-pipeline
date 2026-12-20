"""Documents keyed by the SHA-256 of their bytes, every arrival, and idempotency keys.

Revision ID: 0001
Revises:
Create Date: 2026-12-19
"""

from alembic import op

revision = "0001"
down_revision = None
branch_labels = None
depends_on = None


def upgrade() -> None:
    # index_entries (phase 4) needs pgvector; create the extension up front.
    op.execute("CREATE EXTENSION IF NOT EXISTS vector")

    # One row per distinct file. The key IS the hash of the raw bytes.
    op.execute(
        """
        CREATE TABLE documents (
          sha256               char(64) PRIMARY KEY CHECK (sha256 ~ '^[0-9a-f]{64}$'),
          byte_size            bigint   NOT NULL CHECK (byte_size > 0),
          media_type           text     NOT NULL
                               CHECK (media_type IN ('text/html', 'application/pdf')),
          blob_key             text     NOT NULL,
          first_seen_at        timestamptz NOT NULL DEFAULT now(),
          active_generation_id bigint   NULL  -- what search sees; FK added with generations
        )
        """
    )

    # Every arrival, duplicates included: "uploaded 3 times, stored once".
    op.execute(
        """
        CREATE TABLE arrivals (
          id              bigserial PRIMARY KEY,
          sha256          char(64) NOT NULL REFERENCES documents,
          source          text NOT NULL CHECK (source IN ('upload', 'edgar')),
          filename        text,
          source_url      text,
          idempotency_key text UNIQUE,
          received_at     timestamptz NOT NULL DEFAULT now()
        )
        """
    )
    op.execute("CREATE INDEX arrivals_sha256 ON arrivals (sha256)")

    # A replayed request with the same Idempotency-Key gets the stored response back.
    op.execute(
        """
        CREATE TABLE idempotency_keys (
          key            text PRIMARY KEY,
          request_sha256 char(64) NOT NULL,  -- hash of the uploaded bytes
          response       jsonb NOT NULL,     -- {"status_code": ..., "body": {...}}
          created_at     timestamptz NOT NULL DEFAULT now()
        )
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE idempotency_keys")
    op.execute("DROP TABLE arrivals")
    op.execute("DROP TABLE documents")
