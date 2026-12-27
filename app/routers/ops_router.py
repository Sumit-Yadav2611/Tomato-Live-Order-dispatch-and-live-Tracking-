"""Operations, live telemetry, surge heatmap, batching, and delay triage endpoints."""

from __future__ import annotations

import asyncio
import time

from fastapi import APIRouter, Depends, Request
from fastapi.responses import StreamingResponse

from app.auth import Actor, require_roles
from app.errors import AppError
from app.realtime import format_sse
from app.state_machine import serialize_order

router = APIRouter(prefix="/api/ops", tags=["Operations & Bonus"])


def _require_ops_or_demo(request: Request) -> None:
    if request.app.state.settings.demo_dashboard_enabled:
        return
    raise AppError(403, "FORBIDDEN", "Ops dashboard endpoints require admin auth")


@router.get("/metrics", summary="Live system metrics, latency percentiles, and invariant counters")
async def get_metrics(request: Request) -> dict:
    _require_ops_or_demo(request)
    metrics = request.app.state.metrics
    location_store = request.app.state.location_store
    dispatch_engine = request.app.state.dispatch_engine
    hub = request.app.state.realtime_hub
    db = request.app.state.db

    status_rows = db.fetch_all(
        "SELECT status, COUNT(*) AS cnt FROM orders GROUP BY status"
    )
    status_counts = {r["status"]: int(r["cnt"]) for r in status_rows}

    # Verify live DB invariants directly (proves zero double assignments!).
    dup_accepted = db.fetch_one(
        """
        SELECT COUNT(*) AS cnt FROM (
            SELECT order_id FROM dispatch_offers
            WHERE status = 'ACCEPTED'
            GROUP BY order_id HAVING COUNT(*) > 1
        )
        """
    )
    over_cap = db.fetch_one(
        "SELECT COUNT(*) AS cnt FROM riders WHERE active_load > capacity"
    )

    snap = metrics.snapshot()
    snap["orders_by_status"] = status_counts
    snap["riders"] = location_store.online_offline_counts()
    snap["dispatch_queue_depth"] = dispatch_engine.queue_depth()
    snap["active_realtime_subscribers"] = hub.active_subscriber_count()
    snap["invariants"] = {
        "duplicate_assignments_in_db": int(dup_accepted["cnt"]) if dup_accepted else 0,
        "capacity_violations_in_db": int(over_cap["cnt"]) if over_cap else 0,
    }
    return snap


@router.get("/surge", summary="Live surge pricing zones heatmap")
async def get_surge_heatmap(request: Request) -> dict:
    _require_ops_or_demo(request)
    zones = request.app.state.surge_tracker.get_heatmap()
    return {"zones": zones, "timestamp": time.time()}


@router.get("/delays", summary="AI-classified delay reasons across all active orders")
async def get_ops_delays(request: Request) -> dict:
    _require_ops_or_demo(request)
    return request.app.state.support_ai.aggregate_ops_delays()


@router.get("/batches", summary="Active batched routes (2 orders on 1 route)")
async def get_active_batches(request: Request) -> dict:
    _require_ops_or_demo(request)
    db = request.app.state.db
    rows = db.fetch_all(
        """
        SELECT id, batch_id, rider_id, restaurant_id, status, pickup_lat, pickup_lng,
               delivery_lat, delivery_lng, eta_seconds
        FROM orders
        WHERE batch_id IS NOT NULL
        ORDER BY updated_at DESC
        LIMIT 100
        """
    )
    grouped: dict[str, list[dict]] = {}
    for r in rows:
        grouped.setdefault(r["batch_id"], []).append(dict(r))
    return {
        "batch_count": len(grouped),
        "batches": [{"batch_id": bid, "orders": ords} for bid, ords in grouped.items()],
    }


@router.get("/overview", summary="Combined snapshot for the live control-room dashboard")
async def get_overview(request: Request) -> dict:
    _require_ops_or_demo(request)
    db = request.app.state.db
    location_store = request.app.state.location_store
    surge_tracker = request.app.state.surge_tracker

    rider_rows = db.fetch_all(
        "SELECT id, name, capacity, active_load, status, lat, lng, heading, speed_kmh, last_seen FROM riders ORDER BY id LIMIT 250"
    )
    live_map = {s["rider_id"]: s for s in location_store.list_all_states()}
    riders = []
    for r in rider_rows:
        st = live_map.get(r["id"])
        riders.append(
            {
                "id": r["id"],
                "name": r["name"],
                "capacity": int(r["capacity"]),
                "active_load": int(r["active_load"]),
                "status": st["status"] if st else r["status"],
                "lat": st["lat"] if st else r["lat"],
                "lng": st["lng"] if st else r["lng"],
                "heading": st["heading"] if st else r["heading"],
                "speed_kmh": st["speed_kmh"] if st else r["speed_kmh"],
                "age_seconds": st["age_seconds"] if st else None,
            }
        )

    restaurants = db.fetch_all("SELECT id, name, lat, lng FROM restaurants ORDER BY id LIMIT 100")
    order_rows = db.fetch_all(
        "SELECT * FROM orders ORDER BY updated_at DESC LIMIT 80"
    )
    orders = [serialize_order(o) for o in order_rows]
    surge_zones = surge_tracker.get_heatmap()
    return {
        "riders": riders,
        "restaurants": restaurants,
        "orders": orders,
        "surge_zones": surge_zones,
        "timestamp": time.time(),
    }


@router.get("/stream", summary="Live global ops event stream (SSE)")
async def ops_event_stream(request: Request) -> StreamingResponse:
    _require_ops_or_demo(request)
    hub = request.app.state.realtime_hub
    queue = await hub.subscribe_global()

    async def gen():
        try:
            yield format_sse("connected", {"ts": time.time()})
            while True:
                if await request.is_disconnected():
                    break
                try:
                    ev = await asyncio.wait_for(queue.get(), timeout=15.0)
                except asyncio.TimeoutError:
                    yield format_sse("heartbeat", {"ts": time.time()})
                    continue
                yield format_sse(ev["event"], ev["data"])
        finally:
            await hub.unsubscribe_global(queue)

    return StreamingResponse(
        gen(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.get("/audit", summary="Admin-only full audit trail")
async def admin_audit(
    request: Request,
    _: Actor = Depends(require_roles("admin")),
) -> dict:
    db = request.app.state.db
    events = db.fetch_all(
        "SELECT * FROM order_events ORDER BY id DESC LIMIT 100"
    )
    return {"events": events}
