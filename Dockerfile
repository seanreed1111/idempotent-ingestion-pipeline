# One image for every role: api, worker, migrate and blob-init.
FROM python:3.15.3-slim-trixie AS build
COPY --from=astral/uv:0.14.0 /uv /uvx /bin/
WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
COPY pyproject.toml uv.lock README.md LICENSE ./
RUN uv sync --locked --no-dev --no-install-project
COPY src ./src
# The manifest ships in the image: docker compose exec api ingest corpus load corpus/quantum.toml
COPY corpus ./corpus
# Editable install, so the src/ that `docker compose watch` syncs is what runs.
RUN uv sync --locked --no-dev

FROM python:3.15.3-slim-trixie
RUN useradd --create-home --uid 10001 app
WORKDIR /app
COPY --from=build --chown=app:app /app /app
ENV PATH="/app/.venv/bin:$PATH" PYTHONUNBUFFERED=1
USER app
