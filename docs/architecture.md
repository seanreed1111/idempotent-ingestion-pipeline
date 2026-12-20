# Architecture of the idempotent ingestion pipeline

How a document gets from an upload (or an EDGAR download) to the search index exactly once, and why search never sees half of one. Written for both people and coding agents; code references are `path::line` at the time of writing.

## Contents

1. [The two rules](#1-the-two-rules)
2. [Containers and data flow](#2-containers-and-data-flow)
3. [Data model](#3-data-model)
4. [Document identity: hashing](#4-document-identity-hashing)
5. [Taking a document in](#5-taking-a-document-in)
6. [Stages, lineage and generations](#6-stages-lineage-and-generations)
7. [The job queue and its locks](#7-the-job-queue-and-its-locks)
8. [stage_guard: claim, skip, done, dead](#8-stage_guard-claim-skip-done-dead)
9. [All-or-nothing publishing](#9-all-or-nothing-publishing)
10. [The reconciler](#10-the-reconciler)
11. [Fetching from EDGAR](#11-fetching-from-edgar)
12. [Protocols: what is swappable](#12-protocols-what-is-swappable)
13. [How the guarantees are tested](#13-how-the-guarantees-are-tested)

## 1. The two rules

This section states what the whole design exists to guarantee.

- **The same bytes are the same document**, however many times and under whatever names they arrive. Identity is the SHA-256 of the raw bytes.
- **The index never changes on a partial failure.** A document's new chunks become searchable in one transaction, only after every stage for that document succeeded. Until then, search keeps the previous complete version, or nothing for a new document.

There is no orchestration framework. Coordination is a Postgres table (`stage_runs`), a job queue in the same Postgres (procrastinate), and a periodic reconciler.

## 2. Containers and data flow

This section shows what runs in Docker Compose and what talks to what.

```mermaid
flowchart TB
    subgraph one-shot
        MIG[migrate: queue schema + alembic]
        BI[blob-init: create bucket]
    end
    PG[(Postgres 18 + pgvector:<br/>documents, stage_runs, jobs, index)]
    SW[(SeaweedFS S3:<br/>raw/ and parsed/ blobs)]
    API[api: FastAPI :8000] --> PG
    API --> SW
    W[worker x3: procrastinate] --> PG
    W --> SW
    W -. optional .-> OL[ollama: compose.ollama.yaml]
    MIG --> PG
    BI --> SW
```

One image plays every role (`Dockerfile`, `compose.yaml`). Compose starts Postgres and SeaweedFS, waits for their health checks, runs `migrate` and `blob-init` to completion, then starts the API and three worker replicas. All ports are bound to `127.0.0.1`.

## 3. Data model

This section lists the tables and the one view that search reads.

```mermaid
erDiagram
    documents ||--o{ arrivals : "every upload or fetch"
    documents ||--o{ stage_runs : "one row per stage and lineage"
    documents ||--o{ generations : "one per full lineage"
    documents |o--|| generations : "active_generation_id"
    documents ||--o{ chunks : "per chunk lineage"
    documents ||--o{ document_metadata : "per metadata lineage"
    generations ||--o{ index_entries : "staged embeddings"
    chunks ||--o{ index_entries : "embedded as"
```

| Table | Key | Purpose | Migration |
| --- | --- | --- | --- |
| `documents` | `sha256` | one row per distinct file; `active_generation_id` is what search sees | `src/ingest/migrations/versions/0001_documents_arrivals_idempotency.py::20` |
| `arrivals` | `id` | every upload or fetch, duplicates included | 0001 |
| `idempotency_keys` | `key` | stored responses for replayed requests | 0001 |
| `stage_runs` | `(sha256, stage, lineage)` | the source of truth for "what is done" | `src/ingest/migrations/versions/0002_stage_runs_generations_chunks.py::18` |
| `generations` | `id`, unique `(sha256, lineage)` | one complete attempt to index a document | 0002 |
| `chunks` | `chunk_id` (derived) | chunk text per chunk lineage | 0002 |
| `document_metadata` | `(sha256, lineage)` | facts per filing: rules, plus the optional model's fills and confidence | 0003 |
| `index_entries` | `(generation_id, chunk_id)` | staged vectors, invisible until their generation is active | `src/ingest/migrations/versions/0004_index_entries_live_index.py::19` |
| `fetch_requests` | `url` | EDGAR URLs to download | 0005 |

`live_index` (`src/ingest/migrations/versions/0004_index_entries_live_index.py::33`) joins each document to the entries of its active generation. It is the only thing search reads. Statuses are `text` with `CHECK` constraints rather than Postgres enums, so adding one is a one-line migration.

## 4. Document identity: hashing

This section explains what is hashed and how the hash reaches every derived row.

`src/ingest/hashing.py::37` hashes a stream of blocks in one pass. The API reads uploads in 1 MiB blocks; the fetcher hashes downloads the same way. Chunk ids are derived, never random: `chunk_id = sha256(doc_sha256 | chunk_lineage | chunk_no)` (`src/ingest/hashing.py::46`), so re-running the chunk stage writes the same ids and the upsert overwrites instead of duplicating. Blob keys are content-derived too: `raw/<sha256>` and `parsed/<sha256>/<parse lineage>.json`.

The parse stage re-hashes the blob it reads and fails loudly on a mismatch (`src/ingest/stages/parse.py::39`), which catches a corrupted or swapped file.

## 5. Taking a document in

This section follows one upload through `record_arrival`.

```mermaid
sequenceDiagram
    participant C as client
    participant A as api
    participant S as SeaweedFS
    participant P as Postgres
    C->>A: POST /documents (file, optional Idempotency-Key)
    A->>A: sha256 while reading 1 MiB blocks
    A->>P: stored response for this key? (replay)
    A->>S: put raw/sha256 (skipped if same size exists)
    A->>P: BEGIN; documents ON CONFLICT DO NOTHING; arrivals; first generation + pending parse row (new docs); idempotency key; COMMIT
    A->>P: defer parse job (after commit)
    A-->>C: 201 new / 200 duplicate (canonical JSON)
```

The code is `src/ingest/documents.py::65`. Concurrent requests with the same `Idempotency-Key` are serialized with a transaction-scoped advisory lock (`src/ingest/documents.py::100`); the same key with other bytes is a 409. For a new document the same transaction calls `ensure_generation` (`src/ingest/documents.py::127`), which writes the pending parse row: the outbox. The job is queued only after the commit (`src/ingest/documents.py::185`). If the process dies in between, the reconciler finds the pending row with no job and queues it.

## 6. Stages, lineage and generations

This section explains how versions decide what re-runs.

Stages and their versions live in one place (`src/ingest/pipeline.py::15`): parse, chunk, metadata, embed, publish. A lineage lists the versions a result was built with, e.g. `parse:1>chunk:2>metadata:1>embed:1@hash-embedder-v1` (`src/ingest/pipeline.py::30`). The embed part records the model, so a new model is a new lineage. When the optional metadata model is on, the metadata part records it too (`metadata:1@rules+ollama:qwen3.5:4b`). Chunk sizes belong to the chunk version (`src/ingest/chunking.py::15`), not to a setting.

A generation is one attempt to index a document with one full lineage (`src/ingest/generations.py::26`). Raising chunk to version 2 changes the lineage from chunk onward: the reconciler creates a new generation per document, the parse row for `parse:1` is already done and is reused, and chunk, metadata, embed and publish run for the new lineage while search keeps serving the old generation.

```mermaid
stateDiagram-v2
    [*] --> building : upload or reconciler
    building --> active : publish, one transaction
    building --> failed : a stage is dead
    building --> superseded : a newer generation was published first
    active --> superseded : a newer generation is published
    failed --> building : ingest replay
    superseded --> [*] : deleted after the grace period
```

## 7. The job queue and its locks

This section shows how procrastinate keeps repeated delivery harmless.

Each stage is a procrastinate task (`src/ingest/tasks.py::32`). The dispatcher (`src/ingest/dispatchers.py::13`) defers with two options:

- `queueing_lock="<stage>:<generation_id>"` (`src/ingest/dispatchers.py::29`): at most one waiting job per stage and generation. A second defer raises `AlreadyEnqueued`, which counts as success. Chaining and the reconciler are therefore safe to repeat.
- `lock="doc:<sha256>"`: jobs for one document never run at the same time, while different documents run in parallel across the workers.

Retries use procrastinate's `RetryStrategy` (5 retries, exponential wait). procrastinate's schema is applied once by `ingest db migrate` (`src/ingest/db.py::36`), guarded by `to_regclass('procrastinate_jobs')` because its SQL isn't re-runnable; Alembic skips `procrastinate_*` objects.

## 8. stage_guard: claim, skip, done, dead

This section explains the bookkeeping every stage shares.

`src/ingest/stages/base.py::157` wraps each stage:

1. **Claim** (`src/ingest/stages/base.py::78`): insert the `stage_runs` row as pending (`ON CONFLICT DO NOTHING`), lock it `FOR UPDATE`, skip if `done` or `dead`, otherwise mark `running` with attempts + 1 and the worker's hostname (the container id).
2. **Work** with upserts only, then `mark_done`, usually in the same transaction as the stage's writes (chunk: `src/ingest/stages/chunk.py::56`).
3. **On an exception** (`src/ingest/stages/base.py::177`): ask the retry strategy whether another attempt is coming. If not, the row becomes `dead` (the dead-letter list, `GET /dead`) and the generation `failed`; otherwise the row becomes `failed` and waits. A cancellation records nothing, exactly like a real crash; the stalled-job recovery handles it.

## 9. All-or-nothing publishing

This section shows the embed-then-publish split that keeps search consistent.

The embed stage (`src/ingest/stages/embed.py::34`) writes vectors into `index_entries` tagged with the generation, 32 chunks at a time. On a retry it embeds only chunks with no entry yet (`src/ingest/stages/embed.py::83`), so a worker killed after batch 5 resumes at batch 6. It is done only when there is exactly one entry per chunk (`src/ingest/stages/embed.py::149`).

The publish stage (`src/ingest/stages/publish.py::20`) runs one transaction:

1. Lock the document row and the generation row (`src/ingest/stages/publish.py::35`). Already active: record done and stop. A newer generation is live: mark this one superseded (generation ids come from a sequence, so a late, older generation never replaces a newer one).
2. Check that 4 of 4 earlier stages are done and that entries = chunks = expected (`src/ingest/stages/publish.py::72`). Any failure rolls everything back.
3. Supersede the old generation, activate this one, move the pointer (`src/ingest/stages/publish.py::154`) and mark publish done, in the same commit.

Under Postgres's default READ COMMITTED isolation, each search statement sees one snapshot: entirely before the publish commit or entirely after it. The new entries were complete before the commit, so no statement can see part of them.

```mermaid
sequenceDiagram
    participant E as embed worker
    participant P as publish worker
    participant DB as Postgres
    participant S as search
    E->>DB: upsert index_entries (generation 2), batch by batch
    S->>DB: SELECT from live_index
    DB-->>S: generation 1 only
    P->>DB: BEGIN, lock, check counts, move pointer
    S->>DB: SELECT from live_index (during publish)
    DB-->>S: generation 1 (commit not visible yet)
    P->>DB: COMMIT
    S->>DB: SELECT from live_index
    DB-->>S: generation 2 only
```

## 10. The reconciler

This section lists the four repairs that run every minute.

`reconcile` (`src/ingest/reconciler.py::193`) is a periodic procrastinate task (`src/ingest/tasks.py::51`) with its own queueing lock and lock, so three workers produce one run a minute and runs never overlap.

1. **Generations** (`src/ingest/reconciler.py::44`): for documents whose generation for today's lineage is missing or still building, `ensure_generation` inserts it and a pending row for the first stage that isn't done. A failed generation counts as existing: it is a tombstone, retried only by `ingest replay` (`src/ingest/replay.py::47`).
2. **Lost jobs** (`src/ingest/reconciler.py::69`): pending or failed rows, or running rows older than 10 minutes, with no `todo`/`doing` job carrying their queueing lock, are queued again. The same check covers `fetch_requests`.
3. **Stalled workers** (`src/ingest/reconciler.py::132`): jobs whose worker missed heartbeats for 30 seconds are re-queued. This is how a SIGKILLed worker's job gets finished.
4. **Garbage** (`src/ingest/reconciler.py::139`): after `INGEST_RECONCILER_GRACE_HOURS` (24), delete superseded generations (their entries cascade), empty failed generations but keep the row, then delete chunks and metadata no remaining generation can use.

## 11. Fetching from EDGAR

This section covers the download path for the real filings.

`corpus/quantum.toml` lists the filings. `load_corpus` (`src/ingest/corpus.py::48`) inserts one `fetch_requests` row per URL and queues a fetch for each one that isn't done. The fetch stage (`src/ingest/stages/fetch.py::27`) hashes while downloading and hands the bytes to the same `record_arrival` as an upload. `EdgarFetcher` sends the User-Agent SEC asks for, limits its request rate (`src/ingest/fetchers.py::47`) and backs off on HTTP 429 and 5xx only. Every fetch job takes the lock `edgar` (`src/ingest/dispatchers.py::37`), so one fetch runs at a time across all workers and the whole stack stays under SEC's limit.

## 12. Protocols: what is swappable

This section lists the `typing.Protocol` interfaces in `src/ingest/ports.py` and their implementations.

| Protocol | Implementations | Where |
| --- | --- | --- |
| `BlobStore` | `S3BlobStore` (SeaweedFS), `LocalDiskBlobStore`, `MemoryBlobStore` | `src/ingest/ports.py::14`, `src/ingest/blobstores.py` |
| `SourceFetcher` | `EdgarFetcher`, `FixtureFetcher` | `src/ingest/ports.py::38`, `src/ingest/fetchers.py` |
| `Parser` | `HtmlParser` (selectolax), `PdfParser` (pypdf) | `src/ingest/ports.py::44`, `src/ingest/parsers.py` |
| `MetadataExtractor` | `RulesExtractor`, `OllamaExtractor`, `RulesThenModelExtractor` (rules always win) | `src/ingest/ports.py::52`, `src/ingest/metadata.py` |
| `Embedder` | `HashEmbedder`, `OllamaEmbedder` | `src/ingest/ports.py::60`, `src/ingest/embedders.py` |
| `Dispatcher` | `ProcrastinateDispatcher`, `InlineDispatcher` | `src/ingest/ports.py::69`, `src/ingest/dispatchers.py` |

There is deliberately no Protocol over the vector index: the all-or-nothing switch needs the index and `documents` in one Postgres transaction, and a swappable store would need a two-phase publish. All three `BlobStore` implementations pass one shared contract suite (`tests/contract/blobstore_contract.py`).

## 13. How the guarantees are tested

This section maps each guarantee to the test that proves it.

| Guarantee | Test |
| --- | --- |
| Same bytes, one document; replayed keys; 20 concurrent uploads | `tests/integration/test_upload_idempotency.py` |
| Re-running a stage writes the same rows | `tests/integration/test_parse_chunk.py` |
| A poisoned chunk never changes search | `tests/integration/test_poisoned_chunk.py` |
| A crash mid-embed leaves nothing visible; the retry resumes | `tests/integration/test_crash_by_cancellation.py` |
| A reader never sees half a generation (with a negative control that must fail) | `tests/integration/test_reader_never_sees_half.py` |
| Publish is repeat-safe; an older generation never wins | `tests/integration/test_publish.py` |
| Lost jobs, version bumps, cleanup, tombstones, replay | `tests/integration/test_reconciler.py` |
| Each EDGAR file fetched once | `tests/integration/test_corpus_load.py` |
| Kill all workers mid-parse; kill the embedding worker (Compose) | `tests/e2e/test_kill_during_parse.py`, `tests/e2e/test_kill_a_worker.py` |

Unit and contract tests run with plain `uv run pytest`; integration tests use testcontainers (or `INGEST_TEST_DATABASE_URL`); end-to-end tests run against the Compose stack in CI.
