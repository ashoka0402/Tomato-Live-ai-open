"""Background worker: consumes the dispatch queue, fires delayed jobs and repairs
anything that was lost. Runs inside the API process by default (RUN_WORKER=true),
or on its own with `python -m app.worker`."""

import asyncio
import logging

from app.bootstrap import build_context, close_context
from app.context import Context
from app.dispatch import service as dispatch
from app.riders.locations import orders_key
from app.tracking import events

log = logging.getLogger("tomato.worker")


class Worker:
    def __init__(self, ctx: Context):
        self.ctx = ctx
        self.tasks: list[asyncio.Task] = []

    async def start(self) -> None:
        s = self.ctx.settings
        await self.ctx.queue.ensure_group()
        await self.restore_rider_orders()
        sweep = max(min(s.sweep_interval_seconds, s.rider_offline_seconds / 2), 0.2)
        self.tasks = [
            asyncio.create_task(self.consume(), name="dispatch-consumer"),
            asyncio.create_task(self._every(0.2, self.ctx.queue.promote_due), name="scheduler"),
            asyncio.create_task(self._every(sweep, self.sweep_offline_riders), name="offline"),
            asyncio.create_task(self._every(sweep, self.sweep_dispatch), name="sweeper"),
            asyncio.create_task(self._every(30, self.restore_rider_orders), name="restore"),
        ]

    async def stop(self) -> None:
        for task in self.tasks:
            task.cancel()
        await asyncio.gather(*self.tasks, return_exceptions=True)

    async def _every(self, seconds: float, job) -> None:
        while True:
            await asyncio.sleep(seconds)
            try:
                await job()
            except asyncio.CancelledError:
                raise
            except Exception:  # a failed sweep must not kill the worker
                log.exception("periodic job %s failed", job.__name__)

    async def consume(self) -> None:
        while True:
            try:
                messages = await self.ctx.queue.read(count=self.ctx.settings.dispatch_concurrency)
                if messages:
                    await asyncio.gather(*(self._run(mid, job) for mid, job in messages))
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("queue read failed")
                await asyncio.sleep(1)

    async def _run(self, message_id: str, job: dict) -> None:
        try:
            await dispatch.handle_job(self.ctx, job)
        except Exception:
            log.exception("job failed, will retry: %s", job)
            await self.ctx.queue.enqueue(job, delay=1.0)
        await self.ctx.queue.ack(message_id)

    async def sweep_offline_riders(self) -> None:
        gone = await self.ctx.locations.prune_offline()
        for rider_id in gone:
            if await self.ctx.locations.is_online(rider_id):
                continue  # a ping raced the sweep notification
            for order_id in await self.ctx.redis.smembers(orders_key(rider_id)):
                await events.publish(self.ctx, order_id, "rider_offline", rider_id=rider_id, rider_online=False, eta=None, eta_seconds=None)
        if gone:
            log.info("%d rider(s) went offline", len(gone))

    async def sweep_dispatch(self) -> None:
        """Safety net: Postgres knows what should be happening even if Redis lost a job."""
        overdue = await self.ctx.db.fetch(
            "SELECT id FROM offers WHERE status='PENDING' "
            "AND expires_at < clock_timestamp() - interval '2 seconds' LIMIT 200"
        )
        for row in overdue:
            await dispatch.expire_offer(self.ctx, row["id"])
        stuck = await self.ctx.db.fetch(
            "SELECT id FROM orders o WHERE status='READY' AND rider_id IS NULL "
            "AND updated_at < clock_timestamp() - interval '5 seconds' "
            "AND NOT EXISTS (SELECT 1 FROM offers f WHERE f.order_id=o.id AND f.status='PENDING') "
            "ORDER BY ready_at LIMIT 500"
        )
        for row in stuck:
            await dispatch.request_dispatch(self.ctx, row["id"], delay=0.01)  # de-duplicated
        for message_id, job in await self.ctx.queue.reclaim():
            await self._run(message_id, job)

    async def restore_rider_orders(self) -> None:
        """Rebuild rider -> orders sets (used for live tracking) after a Redis restart."""
        rows = await self.ctx.db.fetch(
            "SELECT * FROM orders WHERE status IN ('READY','PICKED_UP') AND rider_id IS NOT NULL"
        )
        for row in rows:
            await events.cache_order(self.ctx, row)


async def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    ctx = await build_context()
    worker = Worker(ctx)
    await worker.start()
    log.info("worker running")
    try:
        await asyncio.gather(*worker.tasks)
    finally:
        await worker.stop()
        await close_context(ctx)


if __name__ == "__main__":
    asyncio.run(main())
