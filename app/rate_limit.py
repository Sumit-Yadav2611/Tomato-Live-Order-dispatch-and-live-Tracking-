"""Sliding-window rate limiter middleware with standard X-RateLimit headers."""

from __future__ import annotations

import threading
import time
from collections import deque
from typing import Callable

from fastapi import Request, Response
from starlette.middleware.base import BaseHTTPMiddleware

from app.auth import try_get_actor_from_header
from app.config import Settings
from app.errors import error_response
from app.metrics import MetricsRegistry


class SlidingWindowLimiter:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._buckets: dict[str, deque[float]] = {}

    def check(self, key: str, limit: int, window_seconds: float = 60.0) -> tuple[bool, int, int]:
        now = time.time()
        cutoff = now - window_seconds
        with self._lock:
            dq = self._buckets.get(key)
            if dq is None:
                dq = deque()
                self._buckets[key] = dq
            while dq and dq[0] <= cutoff:
                dq.popleft()
            if len(dq) >= limit:
                retry_after = max(1, int(window_seconds - (now - dq[0])) + 1)
                return False, 0, retry_after
            dq.append(now)
            remaining = max(0, limit - len(dq))
            reset_at = int(now + window_seconds)
            return True, remaining, reset_at


class RateLimitMiddleware(BaseHTTPMiddleware):
    def __init__(
        self,
        app,
        settings: Settings,
        metrics: MetricsRegistry,
        limiter: SlidingWindowLimiter,
    ) -> None:
        super().__init__(app)
        self.settings = settings
        self.metrics = metrics
        self.limiter = limiter

    async def dispatch(self, request: Request, call_next: Callable) -> Response:
        path = request.url.path
        self.metrics.record_http_request()

        # Skip rate limiting for static UI, docs, health, and streaming endpoints.
        if (
            not self.settings.rate_limit_enabled
            or path in {"/", "/health", "/docs", "/redoc", "/openapi.json"}
            or path.startswith("/static")
            or path.endswith("/track")
            or path.startswith("/ws/")
        ):
            return await call_next(request)

        actor = try_get_actor_from_header(request)
        client_ip = request.client.host if request.client else "unknown"
        identity = f"actor:{actor.id}" if actor else f"ip:{client_ip}"

        if path.endswith("/location"):
            bucket = f"loc:{identity}"
            limit = self.settings.rate_limit_location_per_minute
        elif path.startswith("/api/support/"):
            bucket = f"ai:{identity}"
            limit = self.settings.rate_limit_support_per_minute
        else:
            bucket = f"api:{identity}"
            limit = self.settings.rate_limit_requests_per_minute

        allowed, remaining, reset_or_retry = self.limiter.check(bucket, limit=limit, window_seconds=60.0)
        if not allowed:
            self.metrics.inc("rate_limited_requests")
            rid = getattr(request.state, "request_id", None)
            return error_response(
                status_code=429,
                code="RATE_LIMITED",
                message="Too many requests; please slow down",
                details={"limit_per_minute": limit, "retry_after_seconds": reset_or_retry},
                request_id=rid,
                headers={
                    "Retry-After": str(reset_or_retry),
                    "X-RateLimit-Limit": str(limit),
                    "X-RateLimit-Remaining": "0",
                },
            )

        response = await call_next(request)
        response.headers["X-RateLimit-Limit"] = str(limit)
        response.headers["X-RateLimit-Remaining"] = str(remaining)
        response.headers["X-RateLimit-Reset"] = str(reset_or_retry)
        return response
