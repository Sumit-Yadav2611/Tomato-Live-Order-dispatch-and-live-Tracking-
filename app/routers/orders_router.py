"""Order lifecycle, idempotent creation, and SSE/WebSocket live tracking routes."""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
import uuid

from fastapi import APIRouter, Depends, Header, Query, Request, Response, WebSocket, WebSocketDisconnect
from fastapi.responses import JSONResponse, StreamingResponse

from app.auth import Actor, decode_access_token, get_current_actor, require_roles
from app.errors import AppError
from app.eta import compute_eta
from app.realtime import format_sse
from app.state_machine import (
    TERMINAL_STATUSES,
    apply_order_transition_in_tx,
    assert_can_transition,
    can_view_order,
    serialize_order,
)
from app.models import CreateOrderRequest, UpdateOrderStatusRequest

router = APIRouter(tags=["Orders & Tracking"])


def _canonical_order_hash(actor_id: str, payload: CreateOrderRequest, total: float) -> str:
    canonical = {
        "customer_id": actor_id,
        "restaurant_id": payload.restaurant_id,
        "items": [i.model_dump() for i in payload.items],
        "total": round(total, 2),
        "delivery_location": payload.delivery_location.model_dump() if payload.delivery_location else None,
        "apply_surge": payload.apply_surge,
    }
    blob = json.dumps(canonical, sort_keys=True, separators=(",", ":")).encode("utf-8")
    return hashlib.sha256(blob).hexdigest()


def _rider_location_dict(location_store, rider_id: str | None) -> dict | None:
    if not rider_id:
        return None
    st = location_store.get_rider_state(rider_id)
    if st is None:
        return None
    return {
        "rider_id": st.rider_id,
        "lat": round(st.lat, 6),
        "lng": round(st.lng, 6),
        "heading": st.heading,
        "speed_kmh": st.speed_kmh,
        "status": st.status,
        "last_seen": st.last_seen,
        "age_seconds": round(max(0.0, time.time() - st.last_seen), 1),
    }


def _order_events(db, order_id: str) -> list[dict]:
    rows = db.fetch_all(
        """
        SELECT event_type, from_status, to_status, actor_id, actor_role, metadata_json, created_at
        FROM order_events
        WHERE order_id = ?
        ORDER BY created_at ASC, id ASC
        """,
        (order_id,),
    )
    events = []
    for r in rows:
        try:
            meta = json.loads(r["metadata_json"] or "{}")
        except json.JSONDecodeError:
            meta = {}
        events.append(
            {
                "event_type": r["event_type"],
                "from_status": r["from_status"],
                "to_status": r["to_status"],
                "actor_id": r["actor_id"],
                "actor_role": r["actor_role"],
                "metadata": meta,
                "created_at": r["created_at"],
            }
        )
    return events


@router.post("/api/orders", status_code=201, summary="Create an order idempotently")
async def create_order(
    payload: CreateOrderRequest,
    request: Request,
    response: Response,
    idempotency_key: str | None = Header(default=None, alias="Idempotency-Key"),
    actor: Actor = Depends(require_roles("customer", "admin")),
) -> Response:
    db = request.app.state.db
    surge_tracker = request.app.state.surge_tracker
    location_store = request.app.state.location_store
    metrics = request.app.state.metrics
    hub = request.app.state.realtime_hub

    restaurant = db.fetch_one("SELECT * FROM restaurants WHERE id = ?", (payload.restaurant_id,))
    if restaurant is None:
        raise AppError(
            404,
            "RESTAURANT_NOT_FOUND",
            f"Restaurant '{payload.restaurant_id}' not found",
        )

    if payload.items:
        items_sum = sum(item.qty * item.price for item in payload.items)
        base_total = round(payload.total if payload.total is not None else items_sum, 2)
        items_dump = [item.model_dump() for item in payload.items]
    else:
        assert payload.total is not None
        base_total = round(payload.total, 2)
        items_dump = [{"name": "Order Bundle", "qty": 1, "price": base_total}]

    pickup_lat = float(restaurant["lat"])
    pickup_lng = float(restaurant["lng"])
    if payload.delivery_location is not None:
        drop_lat = float(payload.delivery_location.lat)
        drop_lng = float(payload.delivery_location.lng)
    else:
        # Sensible ~1.2km offset near restaurant when minimal test payload omits dropoff coords.
        drop_lat = pickup_lat + 0.009
        drop_lng = pickup_lng + 0.007

    surge_info = surge_tracker.get_zone_surge(pickup_lat, pickup_lng)
    surge_mult = float(surge_info["multiplier"])
    surge_fee = round(base_total * (surge_mult - 1.0), 2) if payload.apply_surge else 0.0
    total = round(base_total + surge_fee, 2)

    req_hash = _canonical_order_hash(actor.id, payload, base_total)
    idem_key = idempotency_key.strip() if idempotency_key and idempotency_key.strip() else None

    replayed = False
    order_row: dict | None = None
    stored_status_code = 201
    stored_body: dict | None = None

    async with db.async_write_tx() as conn:
        if idem_key is not None:
            existing = conn.execute(
                """
                SELECT actor_id, request_hash, order_id, status_code, response_json
                FROM idempotency_keys
                WHERE idempotency_key = ?
                """,
                (idem_key,),
            ).fetchone()
            if existing is not None:
                if existing["actor_id"] != actor.id or existing["request_hash"] != req_hash:
                    raise AppError(
                        409,
                        "IDEMPOTENCY_KEY_REUSED",
                        "Idempotency-Key was already used with a different request payload or actor",
                        details={"idempotency_key": idem_key},
                    )
                replayed = True
                stored_status_code = int(existing["status_code"])
                stored_body = json.loads(existing["response_json"])

        if not replayed:
            order_id = f"ord_{uuid.uuid4().hex[:12]}"
            now = time.time()
            conn.execute(
                """
                INSERT INTO orders (
                    id, customer_id, restaurant_id, status, payment_status,
                    items_json, base_total, surge_multiplier, surge_fee, total,
                    pickup_lat, pickup_lng, delivery_lat, delivery_lng,
                    delivery_address, notes, created_at, updated_at
                ) VALUES (?, ?, ?, 'PLACED', 'PENDING', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    order_id,
                    actor.id,
                    payload.restaurant_id,
                    json.dumps(items_dump),
                    base_total,
                    surge_mult,
                    surge_fee,
                    total,
                    pickup_lat,
                    pickup_lng,
                    drop_lat,
                    drop_lng,
                    payload.delivery_address,
                    payload.notes,
                    now,
                    now,
                ),
            )
            db.record_order_event(
                conn,
                order_id=order_id,
                event_type="ORDER_PLACED",
                from_status=None,
                to_status="PLACED",
                actor_id=actor.id,
                actor_role=actor.role,
                metadata={"total": total, "surge_multiplier": surge_mult},
                ts=now,
            )
            row = conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
            order_row = dict(row)
            eta_info = compute_eta(
                order_row,
                location_store,
                surge_tracker,
                avg_prep_seconds=int(restaurant.get("avg_prep_seconds") or 360),
            )
            if eta_info["eta_seconds"] is not None:
                conn.execute(
                    "UPDATE orders SET eta_seconds = ? WHERE id = ?",
                    (eta_info["eta_seconds"], order_id),
                )
                order_row["eta_seconds"] = eta_info["eta_seconds"]
            stored_body = serialize_order(order_row, eta_info=eta_info)
            if idem_key is not None:
                conn.execute(
                    """
                    INSERT INTO idempotency_keys (
                        idempotency_key, actor_id, request_hash, order_id,
                        status_code, response_json, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        idem_key,
                        actor.id,
                        req_hash,
                        order_id,
                        201,
                        json.dumps(stored_body),
                        now,
                    ),
                )

    if replayed:
        metrics.inc("orders_idempotent_replays")
        return JSONResponse(
            status_code=stored_status_code,
            content=stored_body,
            headers={"X-Idempotent-Replay": "true"},
        )

    assert order_row is not None and stored_body is not None
    metrics.inc("orders_created")
    await hub.publish_order(
        order_row["id"],
        "status_changed",
        {
            "order_id": order_row["id"],
            "from_status": None,
            "status": "PLACED",
            "eta_seconds": stored_body.get("eta_seconds"),
            "eta_minutes": stored_body.get("eta_minutes"),
        },
    )
    return JSONResponse(status_code=201, content=stored_body)


@router.get("/api/orders/{order_id}", summary="Get live order details, ETA, and timeline")
async def get_order(
    order_id: str,
    request: Request,
    actor: Actor = Depends(get_current_actor),
) -> dict:
    db = request.app.state.db
    location_store = request.app.state.location_store
    surge_tracker = request.app.state.surge_tracker

    order = db.fetch_one("SELECT * FROM orders WHERE id = ?", (order_id,))
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")
    if not can_view_order(actor, order):
        raise AppError(403, "FORBIDDEN", "You are not authorized to view this order")

    eta_info = compute_eta(order, location_store, surge_tracker)
    rider_loc = _rider_location_dict(location_store, order.get("rider_id"))
    events = _order_events(db, order_id)
    return serialize_order(order, events=events, eta_info=eta_info, rider_location=rider_loc)


@router.post("/api/orders/{order_id}/status", summary="Transition order state")
async def update_order_status(
    order_id: str,
    payload: UpdateOrderStatusRequest,
    request: Request,
    actor: Actor = Depends(get_current_actor),
) -> dict:
    db = request.app.state.db
    location_store = request.app.state.location_store
    surge_tracker = request.app.state.surge_tracker
    dispatch_engine = request.app.state.dispatch_engine
    hub = request.app.state.realtime_hub
    metrics = request.app.state.metrics

    existing = db.fetch_one("SELECT * FROM orders WHERE id = ?", (order_id,))
    if existing is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")
    assert_can_transition(actor, existing, payload.status)

    async with db.async_write_tx() as conn:
        updated, prev_status = apply_order_transition_in_tx(
            db,
            conn,
            order_id,
            payload.status,
            actor_id=actor.id,
            actor_role=actor.role,
            reason=payload.reason,
            note=payload.note,
        )

    eta_info = compute_eta(updated, location_store, surge_tracker)
    if eta_info["eta_seconds"] is not None:
        with db.write_tx() as conn:
            conn.execute(
                "UPDATE orders SET eta_seconds = ? WHERE id = ?",
                (eta_info["eta_seconds"], order_id),
            )
        updated["eta_seconds"] = eta_info["eta_seconds"]

    if payload.status == "READY":
        # CRITICAL: dispatch runs asynchronously on the queue, never inside HTTP handler.
        await dispatch_engine.enqueue(order_id, reason="ORDER_READY")
    elif payload.status == "DELIVERED":
        metrics.inc("orders_delivered")
        await dispatch_engine.wake_waiting_orders(limit=10)
    elif payload.status == "CANCELLED":
        metrics.inc("orders_cancelled")
        if updated.get("rider_id"):
            await dispatch_engine.wake_waiting_orders(limit=10)

    rider_loc = _rider_location_dict(location_store, updated.get("rider_id"))
    await hub.publish_order(
        order_id,
        "status_changed",
        {
            "order_id": order_id,
            "from_status": prev_status,
            "status": updated["status"],
            "rider_id": updated.get("rider_id"),
            "eta_seconds": eta_info["eta_seconds"],
            "eta_minutes": eta_info["eta_minutes"],
            "phase": eta_info["phase"],
            "rider_location": rider_loc,
        },
    )
    return serialize_order(updated, eta_info=eta_info, rider_location=rider_loc)


@router.get("/api/orders/{order_id}/track", summary="Live order tracking stream (SSE)")
async def track_order_sse(
    order_id: str,
    request: Request,
    token: str | None = Query(default=None, description="JWT token fallback for EventSource"),
    actor: Actor = Depends(get_current_actor),
) -> StreamingResponse:
    db = request.app.state.db
    location_store = request.app.state.location_store
    surge_tracker = request.app.state.surge_tracker
    hub = request.app.state.realtime_hub

    order = db.fetch_one("SELECT * FROM orders WHERE id = ?", (order_id,))
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")
    if not can_view_order(actor, order):
        raise AppError(403, "FORBIDDEN", "You are not authorized to track this order")

    queue = await hub.subscribe_order(order_id)

    async def event_generator():
        try:
            fresh = db.fetch_one("SELECT * FROM orders WHERE id = ?", (order_id,))
            if fresh is not None:
                eta = compute_eta(fresh, location_store, surge_tracker)
                rider_loc = _rider_location_dict(location_store, fresh.get("rider_id"))
                snapshot = serialize_order(fresh, eta_info=eta, rider_location=rider_loc)
                yield format_sse("snapshot", snapshot)
                if fresh["status"] in TERMINAL_STATUSES:
                    return

            while True:
                if await request.is_disconnected():
                    break
                try:
                    event = await asyncio.wait_for(queue.get(), timeout=15.0)
                except asyncio.TimeoutError:
                    yield format_sse("heartbeat", {"order_id": order_id, "ts": time.time()})
                    continue

                yield format_sse(event["event"], event["data"])
                if event["event"] == "status_changed" and event["data"].get("status") in TERMINAL_STATUSES:
                    break
        finally:
            await hub.unsubscribe_order(order_id, queue)

    return StreamingResponse(
        event_generator(),
        media_type="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "Connection": "keep-alive",
            "X-Accel-Buffering": "no",
        },
    )


@router.websocket("/ws/orders/{order_id}")
async def track_order_ws(websocket: WebSocket, order_id: str) -> None:
    """Live order tracking over WebSocket (parity with SSE endpoint)."""
    app = websocket.app
    settings = app.state.settings
    db = app.state.db
    location_store = app.state.location_store
    surge_tracker = app.state.surge_tracker
    hub = app.state.realtime_hub

    token = websocket.query_params.get("token")
    if not token:
        auth_header = websocket.headers.get("authorization", "")
        if auth_header.lower().startswith("bearer "):
            token = auth_header.split(" ", 1)[1].strip()
    if not token:
        await websocket.close(code=4401, reason="Missing JWT token")
        return

    try:
        actor = decode_access_token(settings, token)
    except AppError:
        await websocket.close(code=4401, reason="Invalid JWT token")
        return

    order = db.fetch_one("SELECT * FROM orders WHERE id = ?", (order_id,))
    if order is None:
        await websocket.close(code=4404, reason="Order not found")
        return
    if not can_view_order(actor, order):
        await websocket.close(code=4403, reason="Forbidden")
        return

    await websocket.accept()
    queue = await hub.subscribe_order(order_id)
    try:
        eta = compute_eta(order, location_store, surge_tracker)
        rider_loc = _rider_location_dict(location_store, order.get("rider_id"))
        await websocket.send_json(
            {"event": "snapshot", "data": serialize_order(order, eta_info=eta, rider_location=rider_loc)}
        )
        while True:
            try:
                event = await asyncio.wait_for(queue.get(), timeout=15.0)
                await websocket.send_json(event)
                if event["event"] == "status_changed" and event["data"].get("status") in TERMINAL_STATUSES:
                    break
            except asyncio.TimeoutError:
                await websocket.send_json({"event": "heartbeat", "data": {"order_id": order_id, "ts": time.time()}})
    except WebSocketDisconnect:
        pass
    finally:
        await hub.unsubscribe_order(order_id, queue)
