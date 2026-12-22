"""Fans Redis pub/sub messages out to this process's SSE clients over one Redis
connection, so thousands of watchers don't need thousands of connections."""

import asyncio
import json
import logging

import redis.asyncio as redis

log = logging.getLogger("tomato.hub")
_KEEPALIVE_CHANNEL = "events:hub"
QUEUE_SIZE = 256


class EventHub:
    def __init__(self, client: redis.Redis):
        self.pubsub = client.pubsub()
        self.subscribers: dict[str, set[asyncio.Queue]] = {}
        self._confirmed: dict[str, asyncio.Event] = {}
        self._lock = asyncio.Lock()
        self._reader: asyncio.Task | None = None

    async def start(self) -> None:
        await self.pubsub.subscribe(_KEEPALIVE_CHANNEL)
        self._reader = asyncio.create_task(self._read(), name="pubsub-reader")

    async def stop(self) -> None:
        for queues in self.subscribers.values():
            for queue in queues:
                self._offer(queue, None)  # tells streams to close
        if self._reader:
            self._reader.cancel()
            await asyncio.gather(self._reader, return_exceptions=True)
        await self.pubsub.aclose()

    @staticmethod
    def _offer(queue: asyncio.Queue, item) -> None:
        if queue.full():  # slow client: drop the oldest event, keep the newest
            queue.get_nowait()
        queue.put_nowait(item)

    async def _read(self) -> None:
        while True:
            try:
                message = await self.pubsub.get_message(timeout=1.0)
                if not message:
                    continue
                if message["type"] == "subscribe":
                    event = self._confirmed.get(message["channel"])
                    if event:
                        event.set()
                elif message["type"] == "message":
                    data = json.loads(message["data"])
                    for queue in list(self.subscribers.get(message["channel"], ())):
                        self._offer(queue, data)
            except asyncio.CancelledError:
                raise
            except Exception:
                log.exception("pub/sub read failed")
                await asyncio.sleep(1)

    async def subscribe(self, channel: str) -> asyncio.Queue:
        queue: asyncio.Queue = asyncio.Queue(maxsize=QUEUE_SIZE)
        async with self._lock:
            first = channel not in self.subscribers
            self.subscribers.setdefault(channel, set()).add(queue)
            if first:
                self._confirmed[channel] = asyncio.Event()
                await self.pubsub.subscribe(channel)
        event = self._confirmed.get(channel)
        if event and not event.is_set():
            try:  # don't snapshot state before Redis is actually delivering
                await asyncio.wait_for(event.wait(), 2)
            except TimeoutError:
                log.warning("subscribe to %s not confirmed", channel)
        return queue

    async def unsubscribe(self, channel: str, queue: asyncio.Queue) -> None:
        async with self._lock:
            queues = self.subscribers.get(channel)
            if not queues:
                return
            queues.discard(queue)
            if not queues:
                del self.subscribers[channel]
                self._confirmed.pop(channel, None)
                await self.pubsub.unsubscribe(channel)
