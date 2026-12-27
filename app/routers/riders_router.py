"""Rider location ingestion, offer listing, and atomic offer acceptance/rejection."""

from __future__ import annotations

import time

from fastapi import APIRouter, Depends, Request

from app.auth import Actor, get_current_actor, require_roles
from app.errors import AppError
from app.eta import compute_eta
from app.models import RiderLocationRequest

router = APIRouter(prefix="/api/riders", tags=["Riders & Dispatch"])


def _assert_rider_access(actor: Actor, rider_id: str) -> None:
    if actor.role == "admin":
        return
    if actor.role == "rider" and actor.id == rider_id:
        return
    raise AppError(403, "FORBIDDEN", "You can only access your own rider resources")


@router.get("/{rider_id}", summary="Get rider state, capacity, and live location")
async def get_rider(
    rider_id: str,
    request: Request,
    actor: Actor = Depends(get_current_actor),
) -> dict:
    _assert_rider_access(actor, rider_id)
    db = request.app.state.db
    location_store = request.app.state.location_store

    rider = db.fetch_one("SELECT * FROM riders WHERE id = ?", (rider_id,))
    if rider is None:
        raise AppError(404, "RIDER_NOT_FOUND", f"Rider '{rider_id}' not found")
    state = location_store.get_rider_state(rider_id)
    return {
        "id": rider["id"],
        "name": rider["name"],
        "capacity": int(rider["capacity"]),
        "active_load": int(rider["active_load"]),
        "available_slots": max(0, int(rider["capacity"]) - int(rider["active_load"])),
        "status": state.status if state else rider["status"],
        "location": (
            {
                "lat": state.lat,
                "lng": state.lng,
                "heading": state.heading,
                "speed_kmh": state.speed_kmh,
                "last_seen": state.last_seen,
                "age_seconds": round(max(0.0, time.time() - state.last_seen), 1),
            }
            if state
            else None
        ),
    }


@router.post("/{rider_id}/location", summary="Ingest rider GPS ping (every ~5s)")
async def update_rider_location(
    rider_id: str,
    payload: RiderLocationRequest,
    request: Request,
    actor: Actor = Depends(require_roles("rider", "admin")),
) -> dict:
    _assert_rider_access(actor, rider_id)
    db = request.app.state.db
    location_store = request.app.state.location_store
    surge_tracker = request.app.state.surge_tracker
    hub = request.app.state.realtime_hub

    rider = db.fetch_one("SELECT id FROM riders WHERE id = ?", (rider_id,))
    if rider is None:
        raise AppError(404, "RIDER_NOT_FOUND", f"Rider '{rider_id}' not found")

    result = location_store.update_location(
        rider_id=rider_id,
        lat=payload.lat,
        lng=payload.lng,
        heading=payload.heading,
        speed_kmh=payload.speed_kmh,
        ts=payload.timestamp,
    )

    # Push live rider_location + recomputed ETA to every active order assigned to this rider.
    active_orders = db.fetch_all(
        """
        SELECT * FROM orders
        WHERE rider_id = ? AND status IN ('READY', 'PICKED_UP')
        """,
        (rider_id,),
    )
    for ord_row in active_orders:
        eta_info = compute_eta(ord_row, location_store, surge_tracker)
        await hub.publish_order(
            ord_row["id"],
            "rider_location",
            {
                "order_id": ord_row["id"],
                "rider_id": rider_id,
                "lat": result["lat"],
                "lng": result["lng"],
                "heading": result["heading"],
                "speed_kmh": result["speed_kmh"],
                "rider_status": result["status"],
                "eta_seconds": eta_info["eta_seconds"],
                "eta_minutes": eta_info["eta_minutes"],
                "distance_remaining_km": eta_info["distance_remaining_km"],
                "phase": eta_info["phase"],
            },
        )
    return result


@router.get("/{rider_id}/offers", summary="List active pending dispatch offers for a rider")
async def list_rider_offers(
    rider_id: str,
    request: Request,
    actor: Actor = Depends(require_roles("rider", "admin")),
) -> dict:
    _assert_rider_access(actor, rider_id)
    db = request.app.state.db

    rider = db.fetch_one("SELECT id FROM riders WHERE id = ?", (rider_id,))
    if rider is None:
        raise AppError(404, "RIDER_NOT_FOUND", f"Rider '{rider_id}' not found")

    now = time.time()
    rows = db.fetch_all(
        """
        SELECT f.id AS offer_id, f.order_id, f.status, f.distance_km, f.score,
               f.batch_with_order_id, f.surge_multiplier, f.offered_at, f.expires_at,
               o.pickup_lat, o.pickup_lng, o.delivery_lat, o.delivery_lng, o.total
        FROM dispatch_offers f
        JOIN orders o ON o.id = f.order_id
        WHERE f.rider_id = ? AND f.status = 'PENDING' AND f.expires_at > ?
        ORDER BY f.offered_at ASC
        """,
        (rider_id, now),
    )
    offers = [
        {
            "offer_id": r["offer_id"],
            "order_id": r["order_id"],
            "status": r["status"],
            "distance_km": r["distance_km"],
            "score": r["score"],
            "batch_with_order_id": r["batch_with_order_id"],
            "surge_multiplier": r["surge_multiplier"],
            "offered_at": r["offered_at"],
            "expires_at": r["expires_at"],
            "seconds_remaining": round(max(0.0, float(r["expires_at"]) - now), 1),
            "order_total": round(float(r["total"]), 2),
            "pickup_location": {"lat": r["pickup_lat"], "lng": r["pickup_lng"]},
            "delivery_location": {"lat": r["delivery_lat"], "lng": r["delivery_lng"]},
        }
        for r in rows
    ]
    return {"offers": offers}


@router.post(
    "/{rider_id}/offers/{offer_id}/accept",
    summary="Atomically accept a dispatch offer (race-proof & timeout-enforced)",
)
async def accept_offer(
    rider_id: str,
    offer_id: str,
    request: Request,
    actor: Actor = Depends(require_roles("rider", "admin")),
) -> dict:
    _assert_rider_access(actor, rider_id)
    dispatch_engine = request.app.state.dispatch_engine
    return await dispatch_engine.accept_offer(rider_id=rider_id, offer_id=offer_id)


@router.post(
    "/{rider_id}/offers/{offer_id}/reject",
    summary="Reject a dispatch offer and cascade immediately to the next rider",
)
async def reject_offer(
    rider_id: str,
    offer_id: str,
    request: Request,
    actor: Actor = Depends(require_roles("rider", "admin")),
) -> dict:
    _assert_rider_access(actor, rider_id)
    dispatch_engine = request.app.state.dispatch_engine
    return await dispatch_engine.reject_offer(rider_id=rider_id, offer_id=offer_id)
