"""The `ingest` command line.

Built on pydantic-settings' CliApp, so the CLI and the app share one way of
reading configuration. Commands that need the database read INGEST_* settings;
`ingest demo` runs on the host and drives Docker Compose.
"""

import sys
from pathlib import Path
from typing import Literal

from pydantic import BaseModel
from pydantic_settings import (
    BaseSettings,
    CliApp,
    CliPositionalArg,
    CliSubCommand,
    SettingsConfigDict,
)

from ingest.config import Settings, get_settings
from ingest.logging import configure_logging


def _settings() -> Settings:
    settings = get_settings()
    configure_logging(uses_json=settings.log_uses_json)
    return settings


class DbMigrate(BaseModel):
    """Apply every database migration (alembic upgrade head). Safe to repeat."""

    async def cli_cmd(self) -> None:
        from ingest.db import migrate

        settings = _settings()
        await migrate(settings.database_url)
        print("database migrated")


class Db(BaseModel):
    """Database commands."""

    migrate: CliSubCommand[DbMigrate]

    def cli_cmd(self) -> None:
        CliApp.run_subcommand(self)


class BlobsInit(BaseModel):
    """Create the raw-file bucket (or local folder) if it is missing. Safe to repeat."""

    async def cli_cmd(self) -> None:
        from ingest.blobstores import S3BlobStore, build_blob_store

        settings = _settings()
        store = build_blob_store(settings)
        if isinstance(store, S3BlobStore):
            created = await store.ensure_bucket()
            print(f"bucket {store.bucket!r} {'created' if created else 'already exists'}")
        else:
            settings.blob_dir.mkdir(parents=True, exist_ok=True)
            print(f"local blob folder ready at {settings.blob_dir}")


class Blobs(BaseModel):
    """Blob store commands."""

    init: CliSubCommand[BlobsInit]

    def cli_cmd(self) -> None:
        CliApp.run_subcommand(self)


class IndexStats(BaseModel):
    """Print the live chunk count for every document."""

    async def cli_cmd(self) -> None:
        from ingest.db import create_engine
        from ingest.index import format_stats, index_stats

        engine = create_engine(_settings().database_url)
        try:
            print(format_stats(await index_stats(engine)))
        finally:
            await engine.dispose()


class Index(BaseModel):
    """Search index commands."""

    stats: CliSubCommand[IndexStats]

    def cli_cmd(self) -> None:
        CliApp.run_subcommand(self)


class CorpusLoad(BaseModel):
    """Queue every filing listed in a corpus manifest for fetching. Safe to repeat."""

    manifest: CliPositionalArg[Path]

    async def cli_cmd(self) -> None:
        from ingest.corpus import load_corpus
        from ingest.queue import app
        from ingest.runtime import get_runtime

        settings = _settings()
        if not settings.sec_user_agent:
            print(
                "warning: INGEST_SEC_USER_AGENT is not set; fetches will fail until it is.",
                file=sys.stderr,
            )
        async with app.open_async():
            rt = get_runtime()
            report = await load_corpus(rt.engine, rt.dispatcher, self.manifest)
        print(
            f"{report.filings} filings: {report.queued} queued, "
            f"{report.already_done} already fetched"
        )


class Corpus(BaseModel):
    """Corpus commands."""

    load: CliSubCommand[CorpusLoad]

    def cli_cmd(self) -> None:
        CliApp.run_subcommand(self)


class InboxLoad(BaseModel):
    """Upload every file in a folder through the API (the offline path)."""

    folder: CliPositionalArg[Path]

    async def cli_cmd(self) -> None:
        from ingest.corpus import load_inbox

        settings = _settings()
        for name, status, sha in await load_inbox(settings.api_url, self.folder):
            print(f"{status} {sha[:12]} {name}")


class Inbox(BaseModel):
    """Offline loading commands."""

    load: CliSubCommand[InboxLoad]

    def cli_cmd(self) -> None:
        CliApp.run_subcommand(self)


class Replay(BaseModel):
    """Reset a dead stage of one document and queue it again."""

    sha: str
    stage: Literal["parse", "chunk", "metadata", "embed", "publish"]

    async def cli_cmd(self) -> None:
        from ingest.queue import app
        from ingest.replay import ReplayError, replay
        from ingest.runtime import get_runtime

        _settings()
        async with app.open_async():
            try:
                d = await replay(get_runtime(), self.sha, self.stage)
            except ReplayError as exc:
                print(f"cannot replay: {exc}", file=sys.stderr)
                raise SystemExit(1) from None
        print(f"queued {d.stage} for {d.sha256[:12]} (generation {d.generation_id})")


class Demo(BaseModel):
    """Run the kill-a-worker demo from your shell (needs Docker; see docs/kill-a-worker-demo.md)."""

    corpus: bool = False
    """Load the Quantum filings from EDGAR instead of the local demo files."""

    api_url: str = "http://127.0.0.1:8000"

    def cli_cmd(self) -> None:
        from ingest.demo import main as run

        run(self.api_url, use_corpus=self.corpus)


class IngestCli(BaseSettings):
    """Idempotent document ingestion pipeline."""

    model_config = SettingsConfigDict(cli_prog_name="ingest", cli_kebab_case=True)

    db: CliSubCommand[Db]
    blobs: CliSubCommand[Blobs]
    index: CliSubCommand[Index]
    corpus: CliSubCommand[Corpus]
    inbox: CliSubCommand[Inbox]
    replay: CliSubCommand[Replay]
    demo: CliSubCommand[Demo]

    def cli_cmd(self) -> None:
        CliApp.run_subcommand(self)


def main(argv: list[str] | None = None) -> None:
    CliApp.run(IngestCli, cli_args=sys.argv[1:] if argv is None else argv)
