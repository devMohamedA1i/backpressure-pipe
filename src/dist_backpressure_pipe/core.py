"""Async producer-consumer pipeline with bounded buffer and drop policies."""

from __future__ import annotations

import asyncio


class BackpressurePipe:
    def __init__(self, maxsize=100, policy="block"):
        if policy not in {"block", "drop_newest", "drop_oldest"}:
            raise ValueError(f"unknown policy: {policy}")
        if maxsize < 1:
            raise ValueError("maxsize must be positive")
        self.maxsize = int(maxsize)
        self.policy = policy
        self.queue = asyncio.Queue(maxsize=self.maxsize)
        self.produced = 0
        self.consumed = 0
        self.dropped = 0
        self.dropped_oldest = 0
        self.max_depth = 0

    def _note_depth(self):
        self.max_depth = max(self.max_depth, self.queue.qsize())

    async def put(self, item):
        if self.policy == "block":
            await self.queue.put(item)
            self.produced += 1
            self._note_depth()
            return True
        if self.queue.full():
            if self.policy == "drop_newest":
                self.dropped += 1
                return False
            # drop_oldest: evict the head to make room
            try:
                self.queue.get_nowait()
                self.queue.task_done()
                self.dropped_oldest += 1
                self.dropped += 1
            except asyncio.QueueEmpty:
                pass
        self.queue.put_nowait(item)
        self.produced += 1
        self._note_depth()
        return True

    async def get(self):
        item = await self.queue.get()
        self.consumed += 1
        return item

    def task_done(self):
        self.queue.task_done()

    async def run(self, producer, consumer):
        """producer: async iterable; consumer: async callable(item)."""

        async def consume_loop():
            while True:
                item = await self.queue.get()
                if item is _SENTINEL:
                    self.queue.task_done()
                    return
                try:
                    await consumer(item)
                finally:
                    self.consumed += 1
                    self.queue.task_done()

        task = asyncio.create_task(consume_loop())
        async for item in producer:
            await self.put(item)
        await self.queue.put(_SENTINEL)
        await task
        return self.stats()

    def stats(self):
        return {
            "produced": self.produced,
            "consumed": self.consumed,
            "dropped": self.dropped,
            "dropped_oldest": self.dropped_oldest,
            "max_depth": self.max_depth,
            "depth": self.queue.qsize(),
            "policy": self.policy,
            "maxsize": self.maxsize,
        }


class _Sentinel:
    pass


_SENTINEL = _Sentinel()
