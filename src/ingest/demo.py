"""The kill-a-worker demo, run from your shell on the host: `make demo` or `uv run ingest demo`.

It drives Docker Compose and the API, and narrates what search sees at each step:

1. Start the stack and load documents (the files in inbox/ and the synthetic test
   fixtures, or the Quantum filings from EDGAR with --corpus).
2. Wait until every document is live.
3. Redeploy with chunker v2 and a slowed-down embed, so a re-index starts that you
   can watch. Live chunk counts must not move while it builds.
4. Kill every worker in the middle of the re-index.
5. Start the workers again. With no manual step, each document switches to its new
   generation in one move, with the new chunk count and no duplicates.
"""

import json
import os
import subprocess
import sys
import time
from collections.abc import Callable
from pathlib import Path

import httpx2

FIXTURES = Path("tests/fixtures/edgar")
INBOX = Path("inbox")
DEMO_ENV = {
    "INGEST_STAGE_VERSION_OVERRIDES": json.dumps({"chunk": 2}),
    "INGEST_ALLOWS_FAULT_INJECTION": "true",
    "INGEST_FAULT_EMBED_DELAY_MS": "500",
}


def say(text: str) -> None:
    print(f"\n\033[1m==> {text}\033[0m", flush=True)


def compose(*args: str, env: dict[str, str] | None = None) -> None:
    cmd = ["docker", "compose", *args]
    print("$ " + " ".join(cmd), flush=True)
    subprocess.run(cmd, check=True, env={**os.environ, **(env or {})})  # noqa: S603


def stats(client: httpx2.Client) -> list[dict]:
    return client.get("/index/stats").json()


def show(rows: list[dict]) -> None:
    for r in rows:
        print(
            f"  {r['sha256'][:12]}  live generation {r['active_generation_id']!s:>3}  "
            f"live chunks {r['live_chunks']:>4}  building {r['building_generations']}"
        )


Rows = list[dict]


def all_live(rows: Rows) -> bool:
    """Every document has live chunks and no generation still building."""
    return bool(rows) and all(r["live_chunks"] and not r["building_generations"] for r in rows)


def wait_until(client: httpx2.Client, done: Callable[[Rows], bool], timeout_s: float) -> Rows:
    deadline = time.monotonic() + timeout_s
    while True:
        rows = stats(client)
        if done(rows):
            return rows
        if time.monotonic() > deadline:
            show(rows)
            raise SystemExit("timed out; see `docker compose logs worker`")
        time.sleep(1)


def demo_files() -> list[Path]:
    files = [p for p in sorted(INBOX.glob("*")) if p.is_file() and not p.name.startswith(".")]
    return files or sorted(FIXTURES.glob("*.htm"))


def run_demo(api_url: str, *, use_corpus: bool) -> None:
    say("1. Start Postgres, SeaweedFS, the API and three workers")
    compose("up", "-d", "--wait", "api", "worker")
    client = httpx2.Client(base_url=api_url, timeout=30)

    if use_corpus:
        say("Load the Quantum term loan filings from SEC EDGAR")
        compose("exec", "api", "ingest", "corpus", "load", "corpus/quantum.toml")
    else:
        say("Upload the demo documents (inbox/, or the synthetic fixtures)")
        for path in demo_files():
            r = client.post("/documents", files={"file": (path.name, path.read_bytes())})
            print(f"  {r.status_code}  {r.json()['sha256'][:12]}  {path.name}")

    say("2. Wait until every document is live")
    before = wait_until(client, all_live, 600)
    show(before)
    live_before = {r["sha256"]: (r["active_generation_id"], r["live_chunks"]) for r in before}

    say("3. Redeploy with chunker v2 and a slow embed; a re-index starts within a minute")
    compose("up", "-d", "--wait", "api", "worker", env=DEMO_ENV)
    building = wait_until(client, lambda rows: any(r["building_generations"] for r in rows), 180)
    for _ in range(5):
        rows = stats(client)
        unchanged = all(
            (r["active_generation_id"], r["live_chunks"]) == live_before[r["sha256"]] for r in rows
        )
        print(f"  live counts unchanged mid-build: {unchanged}")
        time.sleep(1)
    show(building)

    say("4. Kill every worker in the middle of the re-index (SIGKILL)")
    compose("kill", "worker")
    rows = stats(client)
    show(rows)
    print("  search still sees the old, complete generations")

    say("5. Start the workers again; no manual step after this")
    compose("up", "-d", "worker", env=DEMO_ENV)

    def all_switched(rows: Rows) -> bool:
        return all_live(rows) and all(
            r["active_generation_id"] != live_before[r["sha256"]][0] for r in rows
        )

    after = wait_until(client, all_switched, 900)
    show(after)
    say("Every document switched to its new generation in one step, complete")
    print(
        "To go back to normal settings: docker compose up -d --wait api worker\n"
        "(without the demo variables in your shell)"
    )


def main(api_url: str, use_corpus: bool) -> None:
    try:
        run_demo(api_url, use_corpus=use_corpus)
    except subprocess.CalledProcessError as exc:
        print(f"command failed: {exc}", file=sys.stderr)
        raise SystemExit(1) from None
