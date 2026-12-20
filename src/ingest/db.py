"""Database engine and migrations.

SQL in this repo is written out by hand with sqlalchemy.text(), so every query
that matters for idempotency can be read and explained line by line.
"""

import asyncio
from pathlib import Path

import psycopg
from alembic import command
from alembic.config import Config
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

MIGRATIONS_DIR = Path(__file__).parent / "migrations"


def create_engine(database_url: str) -> AsyncEngine:
    return create_async_engine(database_url, pool_pre_ping=True)


def conninfo_from_url(database_url: str) -> str:
    """postgresql+psycopg://... -> postgresql://..., the form psycopg and procrastinate take."""
    return database_url.replace("postgresql+psycopg://", "postgresql://", 1)


def alembic_config(database_url: str) -> Config:
    """Alembic config built in code, so the image needs no alembic.ini."""
    cfg = Config()
    cfg.set_main_option("script_location", str(MIGRATIONS_DIR))
    # ConfigParser treats % as interpolation; escape it in passwords.
    cfg.set_main_option("sqlalchemy.url", database_url.replace("%", "%%"))
    return cfg


async def apply_queue_schema_if_missing(database_url: str) -> bool:
    """Create procrastinate's tables once. Its schema.sql is plain CREATE TABLE/TYPE,
    so it must never run twice: check for procrastinate_jobs first."""
    conninfo = conninfo_from_url(database_url)
    async with await psycopg.AsyncConnection.connect(conninfo) as conn:
        cur = await conn.execute("SELECT to_regclass('procrastinate_jobs') IS NOT NULL")
        row = await cur.fetchone()
    if row and row[0]:
        return False
    from ingest.queue import app_bound_to

    with app_bound_to(conninfo) as queue_app:
        async with queue_app.open_async():
            await queue_app.schema_manager.apply_schema_async()
    return True


async def migrate(database_url: str) -> None:
    """The job queue's schema if missing, then every Alembic migration (upgrade head)."""
    await apply_queue_schema_if_missing(database_url)
    await asyncio.to_thread(command.upgrade, alembic_config(database_url), "head")
