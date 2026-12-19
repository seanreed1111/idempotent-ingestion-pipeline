"""What a stage needs to run: settings, database, blob store, dispatcher, models.

Workers build one Runtime from settings on first use; tests install their own
with set_runtime().
"""

from dataclasses import dataclass, field

from sqlalchemy.ext.asyncio import AsyncEngine

from ingest.config import Settings, get_settings
from ingest.embedders import HashEmbedder, build_embedder
from ingest.metadata import RulesExtractor
from ingest.pipeline import PipelineSpec
from ingest.ports import BlobStore, Dispatcher, Embedder, MetadataExtractor


@dataclass
class Runtime:
    settings: Settings
    engine: AsyncEngine
    blobs: BlobStore
    dispatcher: Dispatcher
    metadata_extractor: MetadataExtractor = field(default_factory=RulesExtractor)
    embedder: Embedder = field(default_factory=HashEmbedder)
    spec: PipelineSpec = field(init=False)

    def __post_init__(self) -> None:
        self.refresh_spec()

    def refresh_spec(self) -> None:
        """Rebuild the stage versions from settings and the embedder's model."""
        self.spec = PipelineSpec.from_settings(self.settings, embed_model=self.embedder.model)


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
            embedder=build_embedder(settings),
        )
    return _runtime


def set_runtime(runtime: Runtime | None) -> None:
    global _runtime
    _runtime = runtime
