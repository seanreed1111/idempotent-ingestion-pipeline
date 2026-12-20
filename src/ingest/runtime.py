"""What a stage needs to run: settings, database, blob store, dispatcher.

Workers build one Runtime from settings on first use; tests install their own
with set_runtime().
"""

from dataclasses import dataclass, field

from sqlalchemy.ext.asyncio import AsyncEngine

from ingest.config import Settings, get_settings
from ingest.metadata import RulesExtractor
from ingest.pipeline import PipelineSpec
from ingest.ports import BlobStore, Dispatcher, MetadataExtractor


@dataclass
class Runtime:
    settings: Settings
    engine: AsyncEngine
    blobs: BlobStore
    dispatcher: Dispatcher
    metadata_extractor: MetadataExtractor = field(default_factory=RulesExtractor)
    spec: PipelineSpec = field(init=False)

    def __post_init__(self) -> None:
        self.spec = PipelineSpec.from_settings(self.settings)


_runtime: Runtime | None = None


def get_runtime() -> Runtime:
    global _runtime
    if _runtime is None:
        from ingest.blobstores import build_blob_store
        from ingest.db import create_engine
        from ingest.dispatchers import ProcrastinateDispatcher
        from ingest.logging import configure_logging
        from ingest.queue import app

        settings = get_settings()
        configure_logging(uses_json=settings.log_uses_json)
        _runtime = Runtime(
            settings=settings,
            engine=create_engine(settings.database_url),
            blobs=build_blob_store(settings),
            dispatcher=ProcrastinateDispatcher(app),
        )
    return _runtime


def set_runtime(runtime: Runtime | None) -> None:
    global _runtime
    _runtime = runtime
