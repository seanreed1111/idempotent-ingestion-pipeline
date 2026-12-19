"""Database engine and migrations.

SQL in this repo is written out by hand with sqlalchemy.text(), so every query
that matters for idempotency can be read and explained line by line.
"""

import asyncio
from pathlib import Path

from alembic import command
from alembic.config import Config
from sqlalchemy.ext.asyncio import AsyncEngine, create_async_engine

MIGRATIONS_DIR = Path(__file__).parent / "migrations"


def create_engine(database_url: str) -> AsyncEngine:
    return create_async_engine(database_url, pool_pre_ping=True)


def alembic_config(database_url: str) -> Config:
    """Alembic config built in code, so the image needs no alembic.ini."""
    cfg = Config()
    cfg.set_main_option("script_location", str(MIGRATIONS_DIR))
    # ConfigParser treats % as interpolation; escape it in passwords.
    cfg.set_main_option("sqlalchemy.url", database_url.replace("%", "%%"))
    return cfg


async def migrate(database_url: str) -> None:
    """Apply every Alembic migration (alembic upgrade head)."""
    await asyncio.to_thread(command.upgrade, alembic_config(database_url), "head")
