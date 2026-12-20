# Shortcuts. Each target is one or two commands you can also run by hand.
.PHONY: up down demo test check

up:            ## start the stack (Postgres, SeaweedFS, API, three workers)
	cp -n .env.example .env || true
	docker compose up -d --wait api worker

down:          ## stop the stack and delete its volumes
	docker compose down -v

demo: up       ## the kill-a-worker demo (docs/kill-a-worker-demo.md)
	uv run ingest demo

test:          ## unit and contract tests (no Docker needed)
	uv run pytest

check:         ## the hard CI gate, locally (integration tests need Docker)
	uv run ruff check && uv run ruff format --check && uv run ty check
	uv run pytest && uv run pytest -m integration
