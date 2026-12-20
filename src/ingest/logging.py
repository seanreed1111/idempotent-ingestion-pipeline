"""structlog setup: JSON lines in containers, readable output on a laptop."""

import logging

import structlog


def configure_logging(*, uses_json: bool) -> None:
    renderer = structlog.processors.JSONRenderer() if uses_json else structlog.dev.ConsoleRenderer()
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,  # sha256, stage, generation_id when bound
            structlog.processors.add_log_level,
            structlog.processors.TimeStamper(fmt="iso", utc=True),
            structlog.processors.StackInfoRenderer(),
            structlog.processors.format_exc_info,
            renderer,
        ],
        wrapper_class=structlog.make_filtering_bound_logger(logging.INFO),
        cache_logger_on_first_use=True,
    )


log = structlog.get_logger("ingest")
