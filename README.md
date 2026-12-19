# idempotent-ingestion-pipeline

A Docker Compose pipeline that turns a pile of loan filings into searchable chunks exactly once, for data and platform teams who need loads they can re-run without fear.

> **Status:** phases 0 to 9 of the build plan are built and tested: the pipeline, its crash tests, the demo and the optional model-based metadata step. The optional Temporal phase is not built. The [build status](#build-status) table has the details.

## Why this exists

Every data team eventually asks the same nervous questions. Did last night's load run twice? Did a crash halfway through leave half a document in search? If we re-run the job, will we get duplicates? Most pipelines answer with "probably not", and the answer only gets tested when something breaks.

This project answers them by design. A document is identified by a fingerprint of its exact bytes, so uploading the same file three times stores it once. A document only becomes searchable in one all-or-nothing step, after every stage of its processing has succeeded, so a crash or a bad page leaves search showing the previous complete version, never a partial one. The demo shows it in about 30 seconds of watching: re-index everything, kill every worker halfway, restart them, and the counts come out exactly right with no manual step.

The target documents are real: the Quantum Corporation term loan agreement and its sixteen amendments, pulled from SEC EDGAR, the kind of "many similar documents, each one distinct" corpus a lender's analysts work with.

## Tech stack at a glance

What the repo uses today:

| Technology | Version | Why it was chosen |
| --- | --- | --- |
| Python | 3.15.3 | Current release; the whole pipeline is async Python |
| uv | 0.14.0 | One fast tool for Python, dependencies and the lock file |
| Docker Compose | v2 or newer | The whole stack starts with one command, on a laptop or in CI |
| Postgres + pgvector | `pgvector/pgvector:1.0.0-pg18-trixie` | Documents, the stage table, the job queue and (later) the vector index in one database |
| procrastinate | 3.12.0 | A job queue that lives in that same Postgres: per-document locks, retries with backoff, periodic tasks, heartbeats |
| SeaweedFS | 4.58 | Free, S3-compatible storage for raw files in one container (MinIO stopped publishing free images) |
| FastAPI + uvicorn | 0.168.3 + 0.58.0 | Async upload and status API |
| SQLAlchemy + psycopg | 2.1.10 + 3.3.10 | Async database access with hand-written SQL, one Postgres driver |
| Alembic | 1.20.1 | Schema migrations, run by a one-shot `migrate` container |
| Ollama | `ollama/ollama:0.40.24` + `qwen3-embedding:0.6b` | Real 1024-dimension embeddings on CPU, no API keys; opt-in through `compose.ollama.yaml` |
| aioboto3 | 15.5.0 | Async S3 client for SeaweedFS |
| selectolax (lexbor) | 1.0.2 | Fast HTML-to-text for EDGAR `.htm` exhibits |
| pypdf | 7.4.2 | PDF text with page numbers; pure Python, BSD-licensed |
| Pydantic / pydantic-settings | 2.14.4 / 2.16.4 | Typed settings from `INGEST_*` environment variables, and the `ingest` CLI from the same models |
| structlog | 26.1.0 | JSON logs in containers with the document hash attached |
| httpx2 | 2.18.1 | Async HTTP client for EDGAR and Ollama calls; drives the API in tests |
| tenacity | 9.2.1 | Backoff on EDGAR's HTTP 429 and 5xx answers only |
| pydantic-evals | 2.82.0 | Scores the optional metadata model against hand-labelled files (dev only, never gates CI) |
| pytest, Hypothesis, testcontainers | 9.2.0, 6.177.1, 4.15.0 | Unit, property and real-Postgres integration tests |
| ruff + ty | 0.17.8 + 1.5.0 | Lint, format and type checks in one fast toolchain |
| gitleaks | 8.30.1 | Blocks committed secrets in pre-commit and CI |
| zizmor | 1.33.1 | Audits the GitHub Actions workflows for unsafe patterns |
| beads (`bd`) | 1.4.0 | Issue tracking that lives in the repo: one epic per build phase |

Not in the code: the optional Temporal phase (phase 10).

## How it works

**Document identity.** `src/ingest/hashing.py` hashes a document's raw bytes with SHA-256 and derives chunk ids from the document hash, the processing lineage and the chunk number. Because every id comes from its inputs, a retried step writes the same rows again instead of new ones.

**Upload, hash, store once.** `POST /documents` reads the upload in 1 MiB blocks and hashes it in the same pass. The bytes go to SeaweedFS under `raw/<sha256>`: the same file always lands on the same key, so writing it twice is harmless (and skipped when the object is already there). Then one Postgres transaction records the document (`ON CONFLICT DO NOTHING`, keyed by the hash) and the arrival. Upload the same file three times under three names and you get one document, three arrivals and one stored object.

An optional `Idempotency-Key` header makes a retried request safe too: the same key with the same file returns the stored first response byte for byte, and the same key with a different file is refused with HTTP 409. The media type comes from the file's first bytes (`%PDF-` or not), never from its name.

```mermaid
flowchart LR
    C[curl upload] --> API[api]
    API -->|sha256 while reading| API
    API -->|raw/sha256, written once| SW[(SeaweedFS)]
    API -->|documents, arrivals, idempotency_keys| PG[(Postgres)]
```

**Filings from SEC EDGAR.** `corpus/quantum.toml` lists the Quantum Corporation term loan filings (the 2021 agreement, its sixteen amendments, a waiver and an agency agreement) by URL. `ingest corpus load corpus/quantum.toml` records one `fetch_requests` row per URL and queues a fetch for each one that isn't done, so loading twice fetches each file once. The fetcher sends the User-Agent SEC asks for (from your local `INGEST_SEC_USER_AGENT`; it refuses to start without one), runs one fetch at a time across all workers at no more than 8 requests a second (SEC allows 10), and backs off on HTTP 429 and 5xx. Downloaded bytes are taken in exactly like an upload. If sec.gov can't be reached, drop the files into `inbox/` and run `ingest inbox load /app/inbox`: the same bytes become the same document either way. The filings are fetched at run time and never committed.

**Stages, queued one at a time.** A new document's upload transaction also creates its first *generation* (one complete attempt to index it) and a `pending` row in `stage_runs` for the parse stage. After the commit, the parse job is queued. Three workers take jobs from procrastinate. Each stage claims its `stage_runs` row (skipping it if it is already `done`), does its work with upserts, marks itself done and queues the next stage:

- **parse** re-hashes the stored bytes (a mismatch fails loudly), turns HTML or PDF into text blocks with sections and pages, and writes `parsed/<sha256>/<lineage>.json`.
- **chunk** groups the blocks into chunks with ids derived from the document hash, the lineage and the chunk number, written with `ON CONFLICT DO UPDATE`, so a re-run rewrites the same rows.
- **metadata** reads facts a search filter can trust from the EDGAR header and the title page with fixed rules: filing date, exhibit number, amendment number ("Amendment No. 15" or "Fifteenth Amendment"), agreement date, borrower and agent. A fact the rules can't find stays empty rather than guessed. An optional model step (`compose.ollama-metadata.yaml`, off by default) asks `qwen3.5:4b` in Ollama for the same facts plus the facility size, with a JSON schema and temperature 0. The rules run first and always win; the model only fills what they left empty, and its name joins the metadata lineage, so turning it on re-runs metadata, embed and publish once while parse and chunk are reused.
- **embed** writes one vector per chunk into a staging table, `index_entries`, tagged with the generation. Nothing there is visible yet. A retry embeds only the chunks that have no entry, so a worker killed after batch 5 of 10 resumes at batch 6. By default vectors come from `HashEmbedder`, a deterministic fake that needs no model download, so the stack starts in seconds and CI stays fast. `compose.ollama.yaml` switches to real embeddings from `qwen3-embedding:0.6b` in Ollama. The model name is part of the lineage, so switching models re-indexes cleanly.
- **publish** goes live in one transaction: lock the document, check that every earlier stage is done and that there is exactly one entry per chunk, then move the document's `active_generation_id` pointer and mark the old generation superseded. Any failed check rolls everything back.

**All or nothing.** Search reads only the `live_index` view, which joins each document to the entries of its active generation. Going live is one `UPDATE` of one pointer, so a search statement sees either the previous complete version or the new complete one, never a mix. If any stage fails for good, the generation is marked `failed`, publish never runs and search keeps the previous version (or nothing, for a new document). An older generation that finishes late never replaces a newer live one.

Every row is keyed by a *lineage* such as `parse:1>chunk:1`. Raising a stage's version in `src/ingest/pipeline.py` (or with `INGEST_STAGE_VERSION_OVERRIDES='{"chunk": 2}'`) changes the lineage from that stage on, so only that stage and later ones need to re-run.

Two procrastinate locks keep this safe to repeat: a queueing lock allows one waiting job per stage and generation, and a per-document lock stops two stages of one document running at once while different documents run in parallel. A stage that keeps failing is retried with backoff, then marked `dead` (the dead-letter list, `GET /dead`) and its generation `failed`. After a fix, `ingest replay --sha <hash> --stage embed` resets that stage and queues it again.

**The reconciler makes the tables true again.** A periodic task runs every minute (`src/ingest/reconciler.py`). It creates today's generation for any document that lacks one, so raising a stage version re-indexes every document while reusing the stages that didn't change. It re-queues any pending stage row whose job was lost (the row is the promise, the job is the delivery), and re-queues jobs whose worker stopped sending heartbeats for 30 seconds, which is how a killed worker's job gets finished. After a grace period (24 hours by default) it deletes superseded generations and unused chunks, and empties failed generations but keeps their row, so a poisoned document is not retried every day.

```mermaid
flowchart LR
    API[api] -->|outbox row + defer| Q[(procrastinate jobs in Postgres)]
    Q --> W[worker x3]
    W --> P[parse] --> C[chunk] --> M[metadata] --> E[embed into staging] --> PUB[publish: move pointer]
    W --> SW[(SeaweedFS)]
    W --> PG[(stage_runs, chunks, index_entries)]
    S[search] --> LV[live_index view] --> PG
    R[reconciler, every minute] -.->|lost or stalled jobs| Q
```

The source files to start with: `src/ingest/api/main.py` (the endpoints), `src/ingest/documents.py` (the store-once transaction), `src/ingest/stages/base.py` (claim, skip, mark done, dead letters), `src/ingest/tasks.py` (the queue tasks and stalled-job recovery), `src/ingest/metadata.py` (the rules), `src/ingest/stages/publish.py` (the all-or-nothing switch) and `src/ingest/ports.py` (the `BlobStore`, `Parser`, `MetadataExtractor`, `Embedder` and `Dispatcher` Protocols).

For the full design, with diagrams and code references, see [docs/architecture.md](docs/architecture.md).

## The kill-a-worker demo

```bash
cp .env.example .env
make demo
```

The demo starts the stack, loads the documents and waits until they are live. It then redeploys with a new chunker version and a slowed-down embed step, kills all three workers in the middle of the re-index and starts them again. It prints what search sees at every step: the old, complete versions until the moment each document switches to its new one. Step by step, with the commands to run by hand: [docs/kill-a-worker-demo.md](docs/kill-a-worker-demo.md).

## Build status

| Phase | What it adds | Status |
| --- | --- | --- |
| 0 | Skeleton, document hashing, CLI shell, CI gate | Done |
| 1 | Upload API, hash while reading, store each file once | Done |
| 2 | Job queue, three workers, parse and chunk stages, stalled-job recovery | Done |
| 3 | Rules-based metadata | Done |
| 4 | Embed into staging, all-or-nothing publish, `live_index` | Done |
| 5 | Reconciler, stalled jobs, dead letters, replay, version bumps | Done |
| 6 | Real embeddings with Ollama (opt-in) | Done |
| 7 | Fetching filings from SEC EDGAR, offline inbox loading | Done |
| 8 | Ollama metadata extraction (optional, non-blocking) | Done |
| 10 | Temporal orchestration (optional stretch) | Not built |
| 9 | Kill-a-worker demo, architecture doc, this README | Done |

The `ingest` CLI: `db migrate`, `blobs init`, `index stats`, `corpus load`, `inbox load`, `replay` and `demo`.

## Setup

You need Docker with Compose v2, and [uv](https://docs.astral.sh/uv/) 0.14.0 or newer for development (uv installs Python 3.15 for you).

```bash
git clone https://github.com/seanreed1111/idempotent-ingestion-pipeline
cd idempotent-ingestion-pipeline
cp .env.example .env          # fake development values only; .env is git-ignored
docker compose up -d --wait api worker
curl -F file=@tests/fixtures/edgar/amendment-15-sample.htm http://127.0.0.1:8000/documents
curl -F file=@tests/fixtures/edgar/amendment-15-sample.htm http://127.0.0.1:8000/documents
```

Both uploads return the same `sha256`; the first says `"is_new_document":true` and the second `false`. `GET /documents/<sha256>` lists every arrival, each stage's status and attempts, the generations and the live chunk count. `docker compose exec api ingest index stats` prints live chunks per document. Compose starts Postgres and SeaweedFS, waits for them to be healthy, runs the one-shot `migrate` and `blob-init` containers, and only then starts the API. Every port is bound to `127.0.0.1`. `docker compose watch` syncs edits under `src/` into the running containers.

For real embeddings, add the Ollama file (the first start downloads the model, about 640 MB, into a volume):

```bash
docker compose -f compose.yaml -f compose.ollama.yaml up -d --wait api worker
```

Put `COMPOSE_FILE=compose.yaml:compose.ollama.yaml` in `.env` to make that the default.

To load the real Quantum filings, set `INGEST_SEC_USER_AGENT="<your project> <your email>"` in `.env` (SEC asks automated clients to identify themselves), restart the stack, then run:

```bash
docker compose exec api ingest corpus load corpus/quantum.toml
docker compose exec api ingest index stats
```

On WSL, keep the clone in the Linux file system (for example `~/code/`), not under `/mnt/c`: file access is much faster and `compose watch` sees changes reliably.

The test fixture `tests/fixtures/edgar/amendment-15-sample.htm` is a synthetic, EDGAR-shaped exhibit written for this repo, not an SEC filing.

Issue tracking uses [beads](https://github.com/gastownhall/beads) 1.4.0. After cloning, run `bd bootstrap` to load the issues, then `bd ready` to see what is next. beads installs its git hooks through `core.hooksPath`, and its pre-commit hook also runs the [pre-commit](https://pre-commit.com/) checks (gitleaks and ruff), so you don't run `pre-commit install` separately.

## Testing and CI

```bash
uv sync
uv run pytest                     # unit and contract tests, no Docker needed
uv run pytest -m integration      # real Postgres and SeaweedFS via testcontainers (needs Docker)
INGEST_ALLOWS_FAULT_INJECTION=true INGEST_FAULT_PARSE_DELAY_MS=8000 INGEST_FAULT_EMBED_DELAY_MS=1000 \
  docker compose up -d --wait api worker && uv run pytest -m e2e   # against the running stack
uv run ruff check && uv run ruff format --check && uv run ty check
gitleaks git                      # reads .gitleaks.toml
uvx zizmor==1.33.1 .github/workflows/
```

Integration tests can also use servers you already run: set `INGEST_TEST_DATABASE_URL` (any Postgres with pgvector; each session creates and drops its own database) and `INGEST_TEST_S3_ENDPOINT` (SeaweedFS started with `deploy/seaweedfs/s3.json`).

Every `BlobStore` implementation (S3, local disk, memory) passes the same contract test suite in `tests/contract/`. The phase 1 done check is `tests/integration/test_upload_idempotency.py`: two uploads give one document, two arrivals and one stored object; a replayed `Idempotency-Key` returns an identical body; a reused key with other bytes gets 409; twenty concurrent uploads of one file create one document. The phase 2 done checks are `tests/integration/test_parse_chunk.py` (a queued document ends with parse and chunk done, and re-running chunk leaves the same chunk ids and count) and `tests/e2e/test_kill_during_parse.py`, which kills all three workers in the middle of a parse, starts them again and checks the document still ends with exactly the expected chunks. The phase 3 done check is `tests/unit/test_rules_metadata.py`: the fixture's amendment number, filing date, exhibit number and parties come out right.

The phase 4 done checks prove the all-or-nothing rule:
- `tests/integration/test_poisoned_chunk.py`: an embedder that always rejects chunk 7 of a re-index leaves search showing the previous generation exactly; the new generation ends `failed` and publish never runs.
- `tests/integration/test_crash_by_cancellation.py`: a "crash" after 5 embed batches leaves nothing visible; the retry embeds only the remaining chunks, with no duplicates.
- `tests/integration/test_reader_never_sees_half.py`: a reader polls `live_index` every 50 ms during a slowed-down re-index and only ever sees one complete generation. Its negative control moves the pointer before embedding, the way a naive pipeline would, and the same reader catches the half-built state, which proves the test can fail.

The phase 5 done checks are `tests/integration/test_reconciler.py` (a deleted job is re-queued in one run; a stuck chain is repaired; bumping the chunk version re-runs chunk, metadata, embed and publish for every document but not parse; cleanup after the grace period; a failed generation is never re-created; replay after a fix) and `tests/e2e/test_kill_a_worker.py`, which SIGKILLs the exact worker container that is part-way through embedding a document and checks that search never sees half of it and that it goes live, complete and with no duplicate entries, with no manual step.

The phase 7 done check is `tests/integration/test_corpus_load.py`: with a fixture fetcher, loading a manifest twice fetches each file once and creates no duplicate documents; a file uploaded by hand and the same file fetched later are one document; and a missing User-Agent fails the fetch without useless retries until the setting is fixed and the load is run again. `tests/unit/test_edgar_fetcher.py` covers the User-Agent, the backoff and the rate limit against a mock server; CI never calls sec.gov.

Anything that depends on a model lives in a separate, non-blocking workflow (`.github/workflows/model-lane.yml`, nightly or by hand). It starts the stack with Ollama and checks that a document indexes with real vectors, and it scores the metadata model with `evals/metadata_eval.py` (pydantic-evals) against the hand-labelled answers in `evals/metadata_labels.toml`. A model problem shows up there and never fails a pull request. The phase 8 checks that do gate CI need no model: `tests/unit/test_ollama_metadata.py` (schema-bound answers, rules always win, the lineage change) and the last test in `tests/integration/test_metadata_stage.py` (turning the model on re-runs from metadata and reuses parse).

CI (`.github/workflows/ci.yml`) runs lint, unit, integration, an end-to-end job that builds and starts the Compose stack, gitleaks over the full history and zizmor, on every push to `main` and every pull request. Workflows start from `permissions: {}`, every action is pinned to a full commit SHA, and gitleaks is checksum-verified before it runs. Any fake password or key in the repo contains `FAKEFAKEFAKE`, and gitleaks is configured to allow exactly those.

## Configuration

All settings are `INGEST_*` environment variables read by one Pydantic settings class (`src/ingest/config.py`). Two-choice settings are booleans whose false value is the safe default. The ones you are most likely to set:

| Variable | Default | Meaning |
| --- | --- | --- |
| `INGEST_DATABASE_URL` | required | `postgresql+psycopg://...` (set in `.env`) |
| `INGEST_BLOB_STORE_USES_S3` | `false` | true: SeaweedFS over S3 (Compose sets true); false: a local folder |
| `INGEST_EMBEDDER_USES_OLLAMA` | `false` | true: real embeddings from Ollama (`compose.ollama.yaml` sets it) |
| `INGEST_METADATA_USES_OLLAMA` | `false` | true: the model fills metadata the rules can't read (`compose.ollama-metadata.yaml` sets it) |
| `INGEST_METADATA_MODEL` | `qwen3.5:4b` | the Ollama model for that step |
| `INGEST_SEC_USER_AGENT` | unset | your project name and contact address; required to fetch from EDGAR |
| `INGEST_SEC_MAX_REQUESTS_PER_SECOND` | `8` | EDGAR request cap (SEC allows 10) |
| `INGEST_STAGE_VERSION_OVERRIDES` | `{}` | raise stage versions without a code change, e.g. `{"chunk": 2}` |
| `INGEST_STAGE_MAX_ATTEMPTS` | `5` | retries per stage job before it is marked dead |
| `INGEST_RECONCILER_GRACE_HOURS` | `24` | how long superseded and failed generations are kept |
| `INGEST_ALLOWS_FAULT_INJECTION` | `false` | must be true for any `INGEST_FAULT_*` delay to apply (demo and tests) |

## License

MIT, see [LICENSE](LICENSE).
