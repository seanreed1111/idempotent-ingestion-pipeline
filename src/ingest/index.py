"""Read side of the index: what search sees (live_index) and per-document stats."""

from dataclasses import dataclass

from sqlalchemy import text
from sqlalchemy.ext.asyncio import AsyncEngine


@dataclass(frozen=True)
class DocumentIndexStats:
    sha256: str
    active_generation_id: int | None
    live_chunks: int
    building_generations: int
    failed_generations: int


async def index_stats(engine: AsyncEngine) -> list[DocumentIndexStats]:
    """Live chunks per document, read in one statement (one consistent snapshot)."""
    async with engine.connect() as conn:
        rows = (
            await conn.execute(
                text(
                    """
                    SELECT d.sha256, d.active_generation_id,
                           (SELECT count(*) FROM live_index l WHERE l.sha256 = d.sha256)
                             AS live_chunks,
                           (SELECT count(*) FROM generations g
                             WHERE g.sha256 = d.sha256 AND g.status = 'building') AS building,
                           (SELECT count(*) FROM generations g
                             WHERE g.sha256 = d.sha256 AND g.status = 'failed') AS failed
                      FROM documents d
                     ORDER BY d.first_seen_at, d.sha256
                    """
                )
            )
        ).all()
    return [
        DocumentIndexStats(r.sha256, r.active_generation_id, r.live_chunks, r.building, r.failed)
        for r in rows
    ]


def format_stats(stats: list[DocumentIndexStats]) -> str:
    lines = [f"{'document':<14} {'live gen':>8} {'live chunks':>11} {'building':>8} {'failed':>6}"]
    for s in stats:
        gen = "-" if s.active_generation_id is None else str(s.active_generation_id)
        lines.append(
            f"{s.sha256[:12]:<14} {gen:>8} {s.live_chunks:>11} "
            f"{s.building_generations:>8} {s.failed_generations:>6}"
        )
    lines.append(f"{len(stats)} documents, {sum(s.live_chunks for s in stats)} live chunks")
    return "\n".join(lines)
