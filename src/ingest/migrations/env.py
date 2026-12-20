"""Alembic environment: migrations run with a plain (sync) psycopg 3 connection."""

from alembic import context
from sqlalchemy import create_engine, pool

config = context.config


def include_object(obj, name, type_, reflected, compare_to) -> bool:
    # The job queue owns its own tables (procrastinate_*); Alembic never touches them.
    return not (name or "").startswith("procrastinate_")


def run_migrations_online() -> None:
    url = config.get_main_option("sqlalchemy.url")
    assert url, "sqlalchemy.url is set by ingest.db.alembic_config"
    engine = create_engine(url, poolclass=pool.NullPool)
    with engine.connect() as connection:
        context.configure(
            connection=connection, target_metadata=None, include_object=include_object
        )
        with context.begin_transaction():
            context.run_migrations()


run_migrations_online()
