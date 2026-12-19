"""The procrastinate app: the job queue lives in the same Postgres as the documents.

Workers run with: procrastinate --app=ingest.queue.app worker
The connection string is read from settings when the pool opens, not at import,
so importing this module needs no environment.
"""

from collections.abc import Generator
from contextlib import contextmanager
from typing import Any

from procrastinate import App, PsycopgConnector
from psycopg_pool import AsyncConnectionPool

from ingest.config import get_settings


def _pool_factory(**kwargs: Any) -> AsyncConnectionPool:
    kwargs.setdefault("conninfo", get_settings().database_conninfo)
    return AsyncConnectionPool(**kwargs)


app = App(connector=PsycopgConnector(pool_factory=_pool_factory), import_paths=["ingest.tasks"])


@contextmanager
def app_bound_to(conninfo: str) -> Generator[App]:
    """The app (same object, same tasks) pointed at another database for a while.

    Used by migrations and tests; open it with `async with app.open_async()` inside.
    """
    import ingest.tasks  # noqa: F401  (registers the tasks on `app`)

    with app.replace_connector(PsycopgConnector(conninfo=conninfo)) as bound:
        yield bound
