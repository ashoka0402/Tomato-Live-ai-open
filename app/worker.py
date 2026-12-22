"""Background worker. Runs inside the API process by default (RUN_WORKER=true),
or on its own with `python -m app.worker`."""

import asyncio
import logging

from app.bootstrap import build_context, close_context
from app.context import Context

log = logging.getLogger("tomato.worker")


class Worker:
    def __init__(self, ctx: Context):
        self.ctx = ctx
        self.tasks: list[asyncio.Task] = []

    def start(self) -> None:
        s = self.ctx.settings
        interval = min(s.sweep_interval_seconds, max(s.rider_offline_seconds / 2, 0.5))
        self.tasks = [asyncio.create_task(self._every(interval, self.sweep_offline_riders))]

    async def stop(self) -> None:
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)

    async def _every(self, seconds: float, job) -> None:
        while True:
            try:
                await job()
            except asyncio.CancelledError:
                raise
            except Exception:  # a failed sweep must not kill the worker
                log.exception("periodic job %s failed", job.__name__)
            await asyncio.sleep(seconds)

    async def sweep_offline_riders(self) -> None:
        gone = await self.ctx.locations.prune_offline()
        if gone:
            log.info("%d rider(s) went offline", len(gone))


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    ctx = await build_context()
    worker = Worker(ctx)
    worker.start()
    log.info("worker running")
    try:
        await asyncio.gather(*worker.tasks)
    finally:
        await worker.stop()
        await close_context(ctx)


if __name__ == "__main__":
    asyncio.run(main())
