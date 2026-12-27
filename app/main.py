"""FastAPI application factory, lifespan background loops, middleware, and dashboard."""

from __future__ import annotations

import asyncio
import logging
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path
from typing import AsyncIterator

from fastapi import FastAPI, Request
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from app import __version__
from app.config import Settings, load_settings
from app.db import Database
from app.dispatch import DispatchEngine
from app.errors import register_exception_handlers
from app.location_store import SpatialGridLocationStore
from app.metrics import MetricsRegistry
from app.rate_limit import RateLimitMiddleware, SlidingWindowLimiter
from app.realtime import RealtimeHub
from app.routers import (
    auth_router,
    eval_router,
    ops_router,
    orders_router,
    payments_router,
    riders_router,
    support_router,
)
from app.support_ai import SupportAIEngine
from app.surge import SurgeTracker

STATIC_DIR = Path(__file__).parent / "static"


async def _location_flush_loop(
    location_store: SpatialGridLocationStore, interval: float
) -> None:
    while True:
        try:
            await asyncio.sleep(interval)
            location_store.flush_to_db()
        except asyncio.CancelledError:
            location_store.flush_to_db()
            break
        except Exception as exc:
            logging.getLogger("tomato_live").exception("Location flush error: %s", exc)


async def _offline_reaper_loop(
    location_store: SpatialGridLocationStore, interval: float
) -> None:
    while True:
        try:
            await asyncio.sleep(interval)
            location_store.reap_offline_riders()
        except asyncio.CancelledError:
            break
        except Exception as exc:
            logging.getLogger("tomato_live").exception("Offline reaper error: %s", exc)


def create_app(settings: Settings | None = None) -> FastAPI:
    cfg = settings or load_settings()
    logging.basicConfig(
        level=getattr(logging, cfg.log_level.upper(), logging.INFO),
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )

    db = Database(cfg.db_path)
    metrics = MetricsRegistry()
    location_store = SpatialGridLocationStore(db, cfg, metrics)
    surge_tracker = SurgeTracker(db, location_store)
    realtime_hub = RealtimeHub(metrics)
    dispatch_engine = DispatchEngine(
        db=db,
        settings=cfg,
        location_store=location_store,
        surge_tracker=surge_tracker,
        realtime_hub=realtime_hub,
        metrics=metrics,
    )
    support_ai = SupportAIEngine(
        db=db,
        settings=cfg,
        location_store=location_store,
        surge_tracker=surge_tracker,
        metrics=metrics,
    )
    limiter = SlidingWindowLimiter()

    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        db.init()
        loaded = location_store.bootstrap_from_db()
        logging.getLogger("tomato_live").info(
            "Tomato Live v%s started (loaded %d online riders, eval_hooks=%s)",
            __version__,
            loaded,
            cfg.enable_eval_hooks,
        )
        dispatch_engine.start()
        flusher_task = asyncio.create_task(
            _location_flush_loop(location_store, cfg.location_flush_interval_seconds),
            name="location-flusher",
        )
        reaper_task = asyncio.create_task(
            _offline_reaper_loop(location_store, cfg.offline_reaper_interval_seconds),
            name="offline-reaper",
        )
        try:
            yield
        finally:
            await dispatch_engine.stop()
            flusher_task.cancel()
            reaper_task.cancel()
            await asyncio.gather(flusher_task, reaper_task, return_exceptions=True)
            db.close()

    app = FastAPI(
        title="Tomato Live — Order Dispatch & Live Tracking API",
        version=__version__,
        description=(
            "High-concurrency food delivery dispatch, live GPS tracking, signed payment webhooks, "
            "grounded tool-calling AI support, route batching, surge pricing, and rate limiting."
        ),
        docs_url="/docs",
        redoc_url="/redoc",
        openapi_url="/openapi.json",
        lifespan=lifespan,
    )

    app.state.settings = cfg
    app.state.db = db
    app.state.metrics = metrics
    app.state.location_store = location_store
    app.state.surge_tracker = surge_tracker
    app.state.realtime_hub = realtime_hub
    app.state.dispatch_engine = dispatch_engine
    app.state.support_ai = support_ai
    app.state.rate_limiter = limiter

    # Request ID & latency header middleware.
    @app.middleware("http")
    async def request_context_middleware(request: Request, call_next):
        rid = request.headers.get("X-Request-Id") or f"req_{uuid.uuid4().hex[:12]}"
        request.state.request_id = rid
        start = time.perf_counter()
        response = await call_next(request)
        elapsed_ms = (time.perf_counter() - start) * 1000.0
        response.headers["X-Request-Id"] = rid
        response.headers["X-Response-Time-Ms"] = f"{elapsed_ms:.2f}"
        return response

    app.add_middleware(
        RateLimitMiddleware,
        settings=cfg,
        metrics=metrics,
        limiter=limiter,
    )
    app.add_middleware(
        CORSMiddleware,
        allow_origins=["*"],
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    register_exception_handlers(app)

    app.include_router(auth_router.router)
    app.include_router(orders_router.router)
    app.include_router(riders_router.router)
    app.include_router(payments_router.router)
    app.include_router(support_router.router)
    app.include_router(ops_router.router)
    app.include_router(eval_router.router)

    if STATIC_DIR.exists():
        app.mount("/static", StaticFiles(directory=str(STATIC_DIR)), name="static")

    @app.get("/", include_in_schema=False)
    async def dashboard():
        index_path = STATIC_DIR / "index.html"
        if index_path.exists():
            return FileResponse(str(index_path))
        return JSONResponse(
            {
                "service": "Tomato Live",
                "version": __version__,
                "docs": "/docs",
                "health": "/health",
            }
        )

    @app.get("/health", tags=["System"], summary="Service health probe")
    async def health() -> dict:
        counts = location_store.online_offline_counts()
        return {
            "status": "ok",
            "service": "tomato-live",
            "version": __version__,
            "dispatch_queue_depth": dispatch_engine.queue_depth(),
            "riders_online": counts["online"],
            "eval_hooks_enabled": cfg.enable_eval_hooks,
        }

    return app


app = create_app()
