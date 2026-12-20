"""Real Postgres for integration tests.

Uses INGEST_TEST_DATABASE_URL when set (any Postgres with pgvector; a fresh
database is created inside it), otherwise starts the pinned pgvector image with
testcontainers, which needs Docker.
"""

import os
import uuid
from collections.abc import AsyncIterator, Iterator

import psycopg
import pytest
from psycopg import sql
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncEngine

from ingest.blobstores import MemoryBlobStore
from ingest.config import Settings
from ingest.db import conninfo_from_url, create_engine, migrate
from ingest.dispatchers import ProcrastinateDispatcher
from ingest.runtime import Runtime, set_runtime

POSTGRES_IMAGE = "pgvector/pgvector:1.0.0-pg18-trixie"


@pytest.fixture(scope="session")
def server_url() -> Iterator[str]:
    """SQLAlchemy URL of a Postgres server we may create databases on."""
    url = os.environ.get("INGEST_TEST_DATABASE_URL")
    if url:
        yield url
        return
    from testcontainers.postgres import PostgresContainer

    with PostgresContainer(
        POSTGRES_IMAGE,
        username="ingest",
        password="test-FAKEFAKEFAKE",
        dbname="ingest",
        driver="psycopg",
    ) as pg:
        yield pg.get_connection_url()


@pytest.fixture(scope="session")
def database_url(server_url: str) -> Iterator[str]:
    """A fresh, migrated database for this test session, dropped afterwards."""
    name = f"ingest_test_{uuid.uuid4().hex[:8]}"
    admin = make_url(server_url).set(drivername="postgresql")
    conninfo = admin.render_as_string(hide_password=False)
    with psycopg.connect(conninfo, autocommit=True) as conn:
        conn.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(name)))
    try:
        yield make_url(server_url).set(database=name).render_as_string(hide_password=False)
    finally:
        with psycopg.connect(conninfo, autocommit=True) as conn:
            conn.execute(
                sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(name))
            )


@pytest.fixture(scope="session")
async def engine(database_url: str) -> AsyncIterator[AsyncEngine]:
    await migrate(database_url)
    eng = create_engine(database_url)
    yield eng
    await eng.dispose()


@pytest.fixture(autouse=True)
async def _empty_tables(engine: AsyncEngine) -> None:
    """Every test starts from empty tables (the schema stays)."""
    async with engine.begin() as conn:
        tables = (
            (
                await conn.execute(
                    text(
                        "SELECT tablename FROM pg_tables WHERE schemaname = 'public' "
                        "AND tablename <> 'alembic_version' AND tablename NOT LIKE 'procrastinate%'"
                    )
                )
            )
            .scalars()
            .all()
        )
        if tables:
            joined = ", ".join(f'"{t}"' for t in tables)
            await conn.execute(text(f"TRUNCATE {joined} RESTART IDENTITY CASCADE"))


class Pipeline:
    """The real job queue and stages on the test database, driven step by step.

    upload() goes through the API in-process; run_until_idle() runs a worker
    until no job is waiting, so every stage that was queued has finished.
    """

    def __init__(self, rt: Runtime, queue_app, client) -> None:
        self.rt = rt
        self.app = queue_app
        self.client = client

    async def upload(self, data: bytes, filename: str = "quantum-amendment-15.htm") -> str:
        r = await self.client.post("/documents", files={"file": (filename, data)})
        assert r.status_code in (200, 201), r.text
        return r.json()["sha256"]

    async def run_until_idle(self) -> None:
        await self.app.run_worker_async(
            wait=False, install_signal_handlers=False, listen_notify=False, concurrency=1
        )

    async def reconcile(self):
        """One reconciler run (the body of the every-minute periodic task)."""
        from ingest.reconciler import reconcile

        return await reconcile(self.rt, self.app.job_manager)

    # --- changing what "today's lineage" is, as a deploy would --------------------

    def bump_stage_version(self, stage: str, version: int = 2) -> None:
        overrides = {**self.rt.settings.stage_version_overrides, stage: version}
        self.update_settings(stage_version_overrides=overrides)

    def update_settings(self, **changes: object) -> None:
        self.rt.settings = self.rt.settings.model_copy(update=changes)
        self.rt.refresh_spec()

    def use_embedder(self, embedder) -> None:
        self.rt.embedder = embedder
        self.rt.refresh_spec()

    async def ensure_generation(self, sha: str) -> int:
        """Reconciler step 1 for one document: today's generation and its first stage."""
        from ingest.generations import ensure_generation

        async with self.rt.engine.begin() as conn:
            deferral = await ensure_generation(conn, sha, self.rt.spec)
        assert deferral is not None
        await self.rt.dispatcher.defer(deferral.stage, deferral.sha256, deferral.generation_id)
        return deferral.generation_id

    # --- reading what happened -----------------------------------------------------

    async def live_rows(self, sha: str) -> dict[str, str]:
        """What search sees for one document: chunk id -> hash of its embedding."""
        async with self.rt.engine.connect() as conn:
            rows = await conn.execute(
                text(
                    "SELECT chunk_id, md5(embedding::text) AS h FROM live_index WHERE sha256 = :s"
                ),
                {"s": sha},
            )
            return {r.chunk_id: r.h for r in rows}

    async def latest_generation(self, sha: str):
        async with self.rt.engine.connect() as conn:
            return (
                await conn.execute(
                    text(
                        "SELECT id, status, expected_chunks FROM generations "
                        "WHERE sha256 = :s ORDER BY id DESC LIMIT 1"
                    ),
                    {"s": sha},
                )
            ).one()

    async def stage_row(self, sha: str, stage: str):
        """The stage_runs row for today's lineage of that stage, or None."""
        async with self.rt.engine.connect() as conn:
            return (
                await conn.execute(
                    text(
                        "SELECT status, attempts, last_error FROM stage_runs "
                        "WHERE sha256 = :s AND stage = :st AND lineage = :l"
                    ),
                    {"s": sha, "st": stage, "l": self.rt.spec.lineage(stage)},
                )
            ).one_or_none()

    async def entry_count(self, generation_id: int) -> tuple[int, int]:
        """(rows, distinct chunks) in index_entries for one generation."""
        async with self.rt.engine.connect() as conn:
            row = (
                await conn.execute(
                    text(
                        "SELECT count(*) AS n, count(DISTINCT chunk_id) AS d FROM index_entries "
                        "WHERE generation_id = :g"
                    ),
                    {"g": generation_id},
                )
            ).one()
            return row.n, row.d


@pytest.fixture
async def pipeline(engine: AsyncEngine, database_url: str) -> AsyncIterator[Pipeline]:
    import httpx2

    from ingest.api.main import create_app
    from ingest.queue import app_bound_to

    with app_bound_to(conninfo_from_url(database_url)) as queue_app:
        async with queue_app.open_async():
            rt = Runtime(
                settings=Settings(database_url=database_url),
                engine=engine,
                blobs=MemoryBlobStore(),
                dispatcher=ProcrastinateDispatcher(queue_app),
            )
            set_runtime(rt)
            api = create_app(engine=engine, blobs=rt.blobs, dispatcher=rt.dispatcher, spec=rt.spec)
            transport = httpx2.ASGITransport(app=api)
            async with httpx2.AsyncClient(transport=transport, base_url="http://test") as client:
                yield Pipeline(rt, queue_app, client)
            set_runtime(None)
