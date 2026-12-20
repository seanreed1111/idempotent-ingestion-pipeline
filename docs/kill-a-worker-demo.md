# Kill-a-worker demo

The 30-second story: re-index every document, kill all the workers halfway, start them again, and search never shows half a document.

## Contents

- [Run it with one command](#run-it-with-one-command)
- [What you will see](#what-you-will-see)
- [The same demo by hand](#the-same-demo-by-hand)
- [Going back to normal](#going-back-to-normal)

## Run it with one command

This section starts the demo with `make`; the next one explains what it prints.

You need Docker with Compose v2 and [uv](https://docs.astral.sh/uv/). On WSL, run it from the Linux file system (for example `~/code/idempotent-ingestion-pipeline`), not under `/mnt/c`.

```bash
cp .env.example .env     # first run only; fake development values
make demo                # or: uv run ingest demo
```

`ingest demo` runs on your machine, not in a container. It drives `docker compose` and reads `GET /index/stats` from the API. By default it uploads the files in `inbox/`, or the two synthetic fixtures when `inbox/` is empty. With `uv run ingest demo --corpus true` it loads the Quantum term loan filings from SEC EDGAR instead, which needs `INGEST_SEC_USER_AGENT` in `.env`.

## What you will see

This section walks the five steps the script narrates, with the guarantee each one shows.

1. **Start:** Postgres, SeaweedFS, the API and three workers come up; `migrate` and `blob-init` run once first.
2. **Everything live:** each document has a live generation and its full chunk count.
3. **Re-index, slowly:** the API and workers are recreated with `INGEST_STAGE_VERSION_OVERRIDES='{"chunk": 2}'` (smaller chunks) and a 500 ms pause before every embed batch. Within a minute the reconciler creates a new generation for every document. The script checks five times that the live counts have not moved while the new generations build.
4. **Kill:** `docker compose kill worker` sends SIGKILL to all three workers. Search still shows the old, complete generations.
5. **Recover:** `docker compose up -d worker` starts them again, and nothing else is done by hand. After the stale heartbeats are noticed (30 s) and the next reconciler run (up to 60 s) re-queues the killed jobs, every document switches to its new generation in one step, with the new chunk count and no duplicates.

```mermaid
sequenceDiagram
    participant You
    participant W as workers x3
    participant R as reconciler (every minute)
    participant DB as Postgres
    You->>W: redeploy with chunk v2 and a slow embed
    R->>DB: new generation per document (building)
    W->>DB: chunk, metadata, embed batches into staging
    You->>W: docker compose kill worker
    Note over DB: live_index still shows the old generations
    You->>W: docker compose up -d worker
    R->>DB: stalled jobs re-queued
    W->>DB: embed resumes at the first missing chunk
    W->>DB: publish: pointer moves in one transaction
    Note over DB: live_index shows the new generations, complete
```

## The same demo by hand

This section lists the commands the script runs, so you can type them one at a time.

```bash
docker compose up -d --wait api worker
curl -F file=@tests/fixtures/edgar/amendment-15-sample.htm http://127.0.0.1:8000/documents
curl -F file=@tests/fixtures/edgar/amendment-16-sample.htm http://127.0.0.1:8000/documents
docker compose exec api ingest index stats               # every document live

export INGEST_STAGE_VERSION_OVERRIDES='{"chunk": 2}' INGEST_ALLOWS_FAULT_INJECTION=true INGEST_FAULT_EMBED_DELAY_MS=500
docker compose up -d --wait api worker                   # recreated with the demo settings
watch -n 1 docker compose exec -T api ingest index stats # live counts never move mid-build

docker compose kill worker                               # all three
docker compose exec api ingest index stats               # unchanged: old generations still live
docker compose up -d worker                              # same shell, so the variables still apply
docker compose exec api ingest index stats               # a few minutes later: new generations, complete
```

Compose passes those three variables into the containers (see the `environment` block in `compose.yaml`). A real change to the chunker edits `STAGE_VERSIONS` in `src/ingest/pipeline.py` instead.

## Going back to normal

This section undoes the demo settings.

```bash
unset INGEST_STAGE_VERSION_OVERRIDES INGEST_ALLOWS_FAULT_INJECTION INGEST_FAULT_EMBED_DELAY_MS
docker compose up -d --wait api worker
```

The documents re-indexed during the demo stay on their chunk v2 generations. That is on purpose: a generation that was replaced is never brought back, because a newer generation always wins. Versions only move forward, so undoing a real change means raising the version again. New uploads use chunk v1 as usual. `make down` stops the stack and deletes its volumes, which is the quickest way to start the demo fresh.
