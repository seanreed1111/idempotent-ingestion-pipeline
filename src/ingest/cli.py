"""The `ingest` command line.

Built on pydantic-settings' CliApp, so the CLI and the app share one way of
reading configuration. Each subcommand is filled in by the build phase that
needs it; until then it says which phase adds it and exits with status 2.
"""

import sys
from typing import NoReturn

from pydantic import BaseModel
from pydantic_settings import BaseSettings, CliApp, CliSubCommand, SettingsConfigDict


def _not_built_yet(command: str, phase: int) -> NoReturn:
    print(f"`ingest {command}` is not built yet; it arrives in phase {phase}.", file=sys.stderr)
    raise SystemExit(2)


class DbMigrate(BaseModel):
    """Create the job queue schema if it is missing, then apply database migrations."""

    def cli_cmd(self) -> None:
        _not_built_yet("db migrate", 1)


class Db(BaseModel):
    """Database commands."""

    migrate: CliSubCommand[DbMigrate]

    def cli_cmd(self) -> None:
        CliApp.run_subcommand(self)


class BlobsInit(BaseModel):
    """Create the raw-file bucket if it is missing."""

    def cli_cmd(self) -> None:
        _not_built_yet("blobs init", 1)


class Blobs(BaseModel):
    """Blob store commands."""

    init: CliSubCommand[BlobsInit]

    def cli_cmd(self) -> None:
        CliApp.run_subcommand(self)


class IndexStats(BaseModel):
    """Print the live chunk count for every document."""

    def cli_cmd(self) -> None:
        _not_built_yet("index stats", 4)


class Index(BaseModel):
    """Search index commands."""

    stats: CliSubCommand[IndexStats]

    def cli_cmd(self) -> None:
        CliApp.run_subcommand(self)


class CorpusLoad(BaseModel):
    """Queue every filing listed in a corpus manifest for fetching."""

    def cli_cmd(self) -> None:
        _not_built_yet("corpus load", 7)


class Corpus(BaseModel):
    """Corpus commands."""

    load: CliSubCommand[CorpusLoad]

    def cli_cmd(self) -> None:
        CliApp.run_subcommand(self)


class InboxLoad(BaseModel):
    """Upload every file in a folder through the API."""

    def cli_cmd(self) -> None:
        _not_built_yet("inbox load", 7)


class Inbox(BaseModel):
    """Offline loading commands."""

    load: CliSubCommand[InboxLoad]

    def cli_cmd(self) -> None:
        CliApp.run_subcommand(self)


class Replay(BaseModel):
    """Reset a dead stage of one document and queue it again."""

    def cli_cmd(self) -> None:
        _not_built_yet("replay", 5)


class Demo(BaseModel):
    """Run the kill-a-worker demo."""

    def cli_cmd(self) -> None:
        _not_built_yet("demo", 9)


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
