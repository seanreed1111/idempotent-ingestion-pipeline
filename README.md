# idempotent-ingestion-pipeline

A Docker Compose pipeline that turns a pile of loan filings into searchable chunks exactly once, for data and platform teams who need loads they can re-run without fear.

> **Status: in progress.** This repo is being built in public, one phase per pull request. Right now it holds phase 0: the project skeleton, document hashing and the CI gate. The [build status](#build-status) table says what works today and what is still coming.

## Why this exists

Every data team eventually asks the same nervous questions. Did last night's load run twice? Did a crash halfway through leave half a document in search? If we re-run the job, will we get duplicates? Most pipelines answer with "probably not", and the answer only gets tested when something breaks.

This project answers them by design. A document is identified by a fingerprint of its exact bytes, so uploading the same file three times stores it once. A document only becomes searchable in one all-or-nothing step, after every stage of its processing has succeeded, so a crash or a bad page leaves search showing the previous complete version, never a partial one. The end goal is a 30-second demo: kill the workers mid-run, restart them, and watch the counts come out exactly right.

## Tech stack at a glance

What the repo uses today:

| Technology | Version | Why it was chosen |
| --- | --- | --- |
| Python | 3.15.3 | Current release; the whole pipeline is async Python |
| uv | 0.14.0 | One fast tool for Python, dependencies and the lock file |
| Pydantic / pydantic-settings | 2.14.4 / 2.16.4 | Typed settings from `INGEST_*` environment variables, and the `ingest` CLI from the same models |
| pytest + Hypothesis | 9.2.0 + 6.177.1 | Tests, including property tests that chunk ids are stable and never collide |
| ruff + ty | 0.17.8 + 1.5.0 | Lint, format and type checks in one fast toolchain |
| gitleaks | 8.30.1 | Blocks committed secrets in pre-commit and CI |
| zizmor | 1.33.1 | Audits the GitHub Actions workflows for unsafe patterns |
| beads (`bd`) | 1.4.0 | Issue tracking that lives in the repo: one epic per build phase |

Planned for later phases (not in the code yet): Postgres 18 with pgvector, the procrastinate job queue, async FastAPI, SeaweedFS for raw files, and Ollama for local embeddings.

## How it works

So far, one piece: **document identity**. `src/ingest/hashing.py` hashes a document's raw bytes with SHA-256 in a single streaming pass, and derives chunk ids from the document hash, the processing lineage and the chunk number. Because every id comes from its inputs, a retried step writes the same rows again instead of new ones. That property is what the later phases build on.

```mermaid
flowchart LR
    B[raw bytes] -->|SHA-256, one pass| H[document id]
    H --> C["chunk id = sha256(doc id | lineage | chunk no)"]
```

The full design (queue, stages, all-or-nothing publishing, reconciler) is described in the build plan and arrives phase by phase.

## Build status

| Phase | What it adds | Status |
| --- | --- | --- |
| 0 | Skeleton, document hashing, CLI shell, CI gate | Done in this pull request |
| 1 | Upload API, hash while streaming, store each file once | Planned |
| 2 | Job queue, three workers, parse and chunk stages | Planned |
| 3 | Rules-based metadata | Planned |
| 4 | All-or-nothing publishing to the search index | Planned |
| 5 | Self-healing reconciler, dead letters, version bumps | Planned |
| 6 | Real embeddings with Ollama (opt-in) | Planned |
| 7 | Fetching filings from SEC EDGAR | Planned |
| 8 | Ollama metadata extraction (optional) | Planned |
| 9 | Kill-a-worker demo | Planned |

The `ingest` CLI already lists every planned subcommand; the ones that are not built yet say which phase adds them and exit with status 2.

## Setup

You need [uv](https://docs.astral.sh/uv/) 0.14.0 or newer. uv installs Python 3.15 for you.

```bash
git clone https://github.com/seanreed1111/idempotent-ingestion-pipeline
cd idempotent-ingestion-pipeline
uv sync
cp .env.example .env          # fake development values only; .env is git-ignored
uv run ingest --help
```

On WSL, keep the clone in the Linux file system (for example `~/code/`), not under `/mnt/c`.

Issue tracking uses [beads](https://github.com/gastownhall/beads) 1.4.0. After cloning, run `bd bootstrap` (or `bd init` if you are starting fresh) to load the issues, then `bd ready` to see what is next. beads installs its git hooks through `core.hooksPath`, and its pre-commit hook also runs the [pre-commit](https://pre-commit.com/) checks (gitleaks and ruff), so you don't run `pre-commit install` separately.

## Testing and CI

```bash
uv run pytest                 # unit and contract tests
uv run ruff check && uv run ruff format --check
uv run ty check
gitleaks git                  # reads .gitleaks.toml
uvx zizmor==1.33.1 .github/workflows/
```

CI (`.github/workflows/ci.yml`) runs the same checks on every push to `main` and every pull request, with read-only permissions, every action pinned to a full commit SHA, and gitleaks verified by checksum before it runs. Any fake password or key in the repo contains `FAKEFAKEFAKE`, and gitleaks is configured to allow exactly those.

## License

MIT, see [LICENSE](LICENSE).
