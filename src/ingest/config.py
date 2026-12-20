"""All runtime settings, read from INGEST_* environment variables.

One Settings class holds every setting the app reads. Two-choice settings are
booleans named so that true reads naturally (INGEST_LOG_USES_JSON), and false is
always the safe default. Each build phase adds the settings it needs.
"""

from functools import lru_cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="INGEST_",
        # An empty Compose interpolation (VAR: ${VAR:-}) means "use the default".
        env_ignore_empty=True,
        extra="ignore",
    )

    log_uses_json: bool = False
    """true: one JSON object per log line (containers); false: readable logs (laptop)."""


@lru_cache(maxsize=1)
def get_settings() -> Settings:
    """The process-wide settings, read once from the environment."""
    return Settings()
