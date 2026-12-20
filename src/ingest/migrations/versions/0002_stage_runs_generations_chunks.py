"""The stage table, index generations and chunks.

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-19
"""

from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


def upgrade() -> None:
    # The source of truth for "what is done". Keyed by hash + stage + lineage.
    op.execute(
        """
        CREATE TABLE stage_runs (
          sha256      char(64) NOT NULL REFERENCES documents,
          stage       text NOT NULL
                      CHECK (stage IN ('parse', 'chunk', 'metadata', 'embed', 'publish')),
          lineage     text NOT NULL,      -- lineage_upto(stage), e.g. 'parse:1>chunk:2'
          status      text NOT NULL
                      CHECK (status IN ('pending', 'running', 'done', 'failed', 'dead')),
          attempts    int  NOT NULL DEFAULT 0,
          input_hash  char(64),           -- hash of what this stage read
          output_hash char(64),           -- hash of what this stage wrote
          output_ref  text,               -- blob key, or the table the rows live in
          worker      text,               -- socket.gethostname(): the container id in Docker
          started_at  timestamptz,
          finished_at timestamptz,
          last_error  text,
          PRIMARY KEY (sha256, stage, lineage)
        )
        """
    )
    op.execute("CREATE INDEX stage_runs_open ON stage_runs (status) WHERE status <> 'done'")

    # One attempt to index a document with one full lineage. Unique, so a retry reuses it.
    op.execute(
        """
        CREATE TABLE generations (
          id              bigserial PRIMARY KEY,
          sha256          char(64) NOT NULL REFERENCES documents,
          lineage         text NOT NULL,
          status          text NOT NULL
                          CHECK (status IN ('building', 'active', 'superseded', 'failed')),
          expected_chunks int,
          created_at      timestamptz NOT NULL DEFAULT now(),
          finished_at     timestamptz,
          last_error      text,
          UNIQUE (sha256, lineage)
        )
        """
    )
    op.execute(
        "ALTER TABLE documents ADD FOREIGN KEY (active_generation_id) REFERENCES generations"
    )
    # Set by the parse stage: flags copies whose text matches another document's.
    op.execute("ALTER TABLE documents ADD COLUMN text_sha256 char(64)")

    op.execute(
        """
        CREATE TABLE chunks (
          chunk_id    char(64) PRIMARY KEY,  -- sha256(doc sha256 | chunk lineage | chunk_no)
          sha256      char(64) NOT NULL REFERENCES documents,
          lineage     text NOT NULL,         -- lineage_upto('chunk')
          chunk_no    int  NOT NULL,
          text        text NOT NULL,
          text_sha256 char(64) NOT NULL,
          page_start  int,
          page_end    int,
          section     text,
          UNIQUE (sha256, lineage, chunk_no)
        )
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE chunks")
    op.execute("ALTER TABLE documents DROP COLUMN text_sha256")
    op.execute("ALTER TABLE documents DROP CONSTRAINT documents_active_generation_id_fkey")
    op.execute("DROP TABLE generations")
    op.execute("DROP TABLE stage_runs")
