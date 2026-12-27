"""In-process async Pub/Sub hub powering SSE and WebSocket live order tracking."""

from __future__ import annotations

import asyncio
import json
import time
from collections import defaultdict
from typing import Any

from app.metrics import MetricsRegistry


class RealtimeHub:
    def __init__(self, metrics: MetricsRegistry) -> None:
        self.metrics = metrics
        self._order_subscribers: dict[str, set[asyncio.Queue[dict[str, Any]]]] = defaultdict(set)
        self._global_subscribers: set[asyncio.Queue[dict[str, Any]]] = set()
        self._lock = asyncio.Lock()

    async def subscribe_order(self, order_id: str) -> asyncio.Queue[dict[str, Any]]:
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=200)
        async with self._lock:
            self._order_subscribers[order_id].add(q)
        return q

    async def unsubscribe_order(
        self, order_id: str, queue: asyncio.Queue[dict[str, Any]]
    ) -> None:
        async with self._lock:
            subs = self._order_subscribers.get(order_id)
            if subs is not None:
                subs.discard(queue)
                if not subs:
                    self._order_subscribers.pop(order_id, None)

    async def subscribe_global(self) -> asyncio.Queue[dict[str, Any]]:
        q: asyncio.Queue[dict[str, Any]] = asyncio.Queue(maxsize=250)
        async with self._lock:
            self._global_subscribers.add(q)
        return q

    async def unsubscribe_global(self, queue: asyncio.Queue[dict[str, Any]]) -> None:
        async with self._lock:
            self._global_subscribers.discard(queue)

    def _enqueue_drop_oldest(
        self, queue: asyncio.Queue[dict[str, Any]], event: dict[str, Any]
    ) -> None:
        if queue.full():
            try:
                queue.get_nowait()
            except asyncio.QueueEmpty:
                pass
        try:
            queue.put_nowait(event)
        except asyncio.QueueFull:
            pass

    async def publish_order(
        self, order_id: str, event_type: str, data: dict[str, Any]
    ) -> None:
        event = {
            "event": event_type,
            "order_id": order_id,
            "timestamp": time.time(),
            "data": data,
        }
        async with self._lock:
            order_queues = list(self._order_subscribers.get(order_id, ()))
            global_queues = list(self._global_subscribers)
        for q in order_queues:
            self._enqueue_drop_oldest(q, event)
        for q in global_queues:
            self._enqueue_drop_oldest(q, event)
        self.metrics.inc("sse_events_published")

    async def publish_global(self, event_type: str, data: dict[str, Any]) -> None:
        event = {
            "event": event_type,
            "timestamp": time.time(),
            "data": data,
        }
        async with self._lock:
            global_queues = list(self._global_subscribers)
        for q in global_queues:
            self._enqueue_drop_oldest(q, event)

    def active_subscriber_count(self) -> int:
        total = len(self._global_subscribers)
        for subs in self._order_subscribers.values():
            total += len(subs)
        return total


def format_sse(event_name: str, data: dict[str, Any]) -> str:
    payload = json.dumps(data, separators=(",", ":"))
    return f"event: {event_name}\ndata: {payload}\n\n"
