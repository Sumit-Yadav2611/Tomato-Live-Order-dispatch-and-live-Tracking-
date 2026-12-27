"""Thread-safe in-memory observability metrics and latency percentiles."""

from __future__ import annotations

import threading
import time
from collections import deque
from typing import Any


def _percentile(values: list[float], pct: float) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = int(round((pct / 100.0) * (len(ordered) - 1)))
    return round(ordered[max(0, min(len(ordered) - 1, idx))], 2)


class MetricsRegistry:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.started_at = time.time()
        self.counters: dict[str, int] = {
            "orders_created": 0,
            "orders_idempotent_replays": 0,
            "orders_delivered": 0,
            "orders_cancelled": 0,
            "location_pings": 0,
            "offers_sent": 0,
            "offers_accepted": 0,
            "offers_rejected": 0,
            "offers_expired": 0,
            "race_conflicts_prevented": 0,
            "double_assignments": 0,
            "capacity_violations": 0,
            "batched_assignments": 0,
            "payments_succeeded": 0,
            "payments_replayed": 0,
            "payments_rejected": 0,
            "riders_marked_offline": 0,
            "support_queries": 0,
            "rate_limited_requests": 0,
            "sse_events_published": 0,
        }
        self._dispatch_latency_ms: deque[float] = deque(maxlen=2000)
        self._location_ingest_ms: deque[float] = deque(maxlen=2000)
        self._http_requests: deque[float] = deque(maxlen=5000)

    def inc(self, key: str, delta: int = 1) -> None:
        with self._lock:
            self.counters[key] = self.counters.get(key, 0) + delta

    def observe_dispatch_ms(self, ms: float) -> None:
        with self._lock:
            self._dispatch_latency_ms.append(ms)

    def observe_location_ms(self, ms: float) -> None:
        with self._lock:
            self._location_ingest_ms.append(ms)

    def record_http_request(self) -> None:
        now = time.time()
        with self._lock:
            self._http_requests.append(now)

    def snapshot(self) -> dict[str, Any]:
        now = time.time()
        with self._lock:
            disp = list(self._dispatch_latency_ms)
            loc = list(self._location_ingest_ms)
            recent_rpm = sum(1 for ts in self._http_requests if now - ts <= 60.0)
            counters = dict(self.counters)
        accepted = counters.get("offers_accepted", 0)
        batched = counters.get("batched_assignments", 0)
        return {
            "uptime_seconds": round(now - self.started_at, 1),
            "requests_last_minute": recent_rpm,
            "counters": counters,
            "dispatch_latency_ms": {
                "p50": _percentile(disp, 50),
                "p95": _percentile(disp, 95),
                "p99": _percentile(disp, 99),
                "samples": len(disp),
            },
            "location_ingest_ms": {
                "p50": _percentile(loc, 50),
                "p95": _percentile(loc, 95),
                "samples": len(loc),
            },
            "batch_rate_pct": round((batched / accepted) * 100.0, 2) if accepted else 0.0,
        }
