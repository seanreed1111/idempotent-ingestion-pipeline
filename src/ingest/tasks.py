"""procrastinate tasks: one per stage, plus the periodic reconciler.

Each task is a thin wrapper: it builds the "will procrastinate retry this?"
question from its own retry strategy and hands the work to the stage function.
"""

from procrastinate import JobContext, RetryStrategy

from ingest.config import StageRetrySettings
from ingest.queue import app
from ingest.reconciler import reconcile
from ingest.runtime import get_runtime
from ingest.stages import STAGE_FUNCTIONS
from ingest.stages.base import WillRetry
from ingest.stages.fetch import run_fetch

_retry_settings = StageRetrySettings()
STAGE_RETRY = RetryStrategy(
    max_attempts=_retry_settings.stage_max_attempts,
    exponential_wait=_retry_settings.stage_retry_exponential_wait,
)


def _will_retry(context: JobContext) -> WillRetry:
    def decide(exc: BaseException) -> bool:
        assert context.job is not None
        return STAGE_RETRY.get_retry_decision(exception=exc, job=context.job) is not None

    return decide


def _register(stage: str) -> None:
    async def run(context: JobContext, sha256: str, generation_id: int) -> None:
        await STAGE_FUNCTIONS[stage](get_runtime(), sha256, generation_id, _will_retry(context))

    run.__name__ = f"{stage}_task"
    app.task(name=stage, retry=STAGE_RETRY, pass_context=True)(run)


for _stage in STAGE_FUNCTIONS:
    _register(_stage)


@app.task(name="fetch", retry=STAGE_RETRY, pass_context=True)
async def fetch_task(context: JobContext, url: str) -> None:
    """Download one EDGAR URL and take it in like an upload (see stages/fetch.py)."""
    await run_fetch(get_runtime(), url, _will_retry(context))


@app.periodic(cron="* * * * *", periodic_id="reconcile")
@app.task(name="reconcile", queueing_lock="reconcile", lock="reconcile", pass_context=True)
async def reconcile_task(context: JobContext, timestamp: int) -> None:
    """Every minute: repair missing generations, lost jobs, stalled workers and garbage.

    procrastinate dedupes periodic defers per tick, so three workers still produce
    one job a minute; the queueing lock and lock stop two runs overlapping.
    """
    await reconcile(get_runtime(), context.app.job_manager)
