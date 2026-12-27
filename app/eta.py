"""Leg-aware dynamic ETA engine using live rider speed and zone traffic factor."""

from __future__ import annotations

import time
from typing import Any

from app.geo import road_distance_km
from app.location_store import SpatialGridLocationStore
from app.surge import SurgeTracker

DEFAULT_SPEED_KMH = 22.0
PICKUP_HANDOFF_SECONDS = 60
DROPOFF_HANDOFF_SECONDS = 30
DEFAULT_PREP_SECONDS = 360


def _travel_seconds(dist_km: float, speed_kmh: float, traffic_factor: float) -> int:
    effective_speed = max(10.0, min(45.0, speed_kmh)) / max(1.0, traffic_factor)
    hours = dist_km / effective_speed
    return max(15, int(round(hours * 3600.0)))


def compute_eta(
    order: dict[str, Any],
    location_store: SpatialGridLocationStore,
    surge_tracker: SurgeTracker | None = None,
    avg_prep_seconds: int = DEFAULT_PREP_SECONDS,
) -> dict[str, Any]:
    """Compute realistic ETA breakdown and delivery phase for an order."""
    status = order["status"]
    pickup_lat = float(order["pickup_lat"])
    pickup_lng = float(order["pickup_lng"])
    drop_lat = float(order["delivery_lat"])
    drop_lng = float(order["delivery_lng"])

    if status == "DELIVERED":
        return {
            "eta_seconds": 0,
            "eta_minutes": 0.0,
            "phase": "DELIVERED",
            "distance_remaining_km": 0.0,
            "traffic_factor": 1.0,
            "speed_kmh": 0.0,
        }
    if status == "CANCELLED":
        return {
            "eta_seconds": None,
            "eta_minutes": None,
            "phase": "CANCELLED",
            "distance_remaining_km": None,
            "traffic_factor": 1.0,
            "speed_kmh": 0.0,
        }

    traffic_factor = 1.0
    if surge_tracker is not None:
        surge = surge_tracker.get_zone_surge(pickup_lat, pickup_lng)
        traffic_factor = float(surge.get("traffic_factor", 1.0))

    rider_id = order.get("rider_id")
    rider_state = location_store.get_rider_state(rider_id) if rider_id else None
    speed_kmh = rider_state.speed_kmh if rider_state else DEFAULT_SPEED_KMH
    now = time.time()

    pickup_to_drop_km = road_distance_km(pickup_lat, pickup_lng, drop_lat, drop_lng)
    delivery_leg_sec = _travel_seconds(pickup_to_drop_km, speed_kmh, traffic_factor)

    if status == "PICKED_UP":
        if rider_state is not None:
            rem_km = road_distance_km(rider_state.lat, rider_state.lng, drop_lat, drop_lng)
        else:
            rem_km = pickup_to_drop_km
        eta_sec = _travel_seconds(rem_km, speed_kmh, traffic_factor) + DROPOFF_HANDOFF_SECONDS
        phase = "PICKED_UP_TO_CUSTOMER"
        return {
            "eta_seconds": eta_sec,
            "eta_minutes": round(eta_sec / 60.0, 1),
            "phase": phase,
            "distance_remaining_km": round(rem_km, 2),
            "traffic_factor": traffic_factor,
            "speed_kmh": round(speed_kmh, 1),
        }

    if status == "READY":
        if rider_state is not None:
            to_pickup_km = road_distance_km(
                rider_state.lat, rider_state.lng, pickup_lat, pickup_lng
            )
            to_pickup_sec = _travel_seconds(to_pickup_km, speed_kmh, traffic_factor)
            eta_sec = to_pickup_sec + PICKUP_HANDOFF_SECONDS + delivery_leg_sec + DROPOFF_HANDOFF_SECONDS
            rem_km = to_pickup_km + pickup_to_drop_km
            phase = "RIDER_TO_PICKUP"
        else:
            # Estimate using nearest online rider or 1.5km fallback.
            nearby = location_store.find_nearby_online(pickup_lat, pickup_lng, radius_km=10.0, limit=1)
            est_pickup_km = (
                road_distance_km(nearby[0].lat, nearby[0].lng, pickup_lat, pickup_lng)
                if nearby
                else 1.5
            )
            to_pickup_sec = _travel_seconds(est_pickup_km, DEFAULT_SPEED_KMH, traffic_factor)
            eta_sec = 45 + to_pickup_sec + PICKUP_HANDOFF_SECONDS + delivery_leg_sec + DROPOFF_HANDOFF_SECONDS
            rem_km = est_pickup_km + pickup_to_drop_km
            phase = "ASSIGNING_RIDER"

        return {
            "eta_seconds": eta_sec,
            "eta_minutes": round(eta_sec / 60.0, 1),
            "phase": phase,
            "distance_remaining_km": round(rem_km, 2),
            "traffic_factor": traffic_factor,
            "speed_kmh": round(speed_kmh, 1),
        }

    # PLACED or ACCEPTED: include remaining restaurant preparation time.
    anchor = float(order.get("accepted_at") or order.get("created_at") or now)
    elapsed = max(0.0, now - anchor)
    prep_remaining = max(60, int(avg_prep_seconds - elapsed))
    eta_sec = prep_remaining + delivery_leg_sec + PICKUP_HANDOFF_SECONDS + DROPOFF_HANDOFF_SECONDS
    if status == "PLACED":
        eta_sec += 60
        phase = "AWAITING_PAYMENT"
    else:
        phase = "PREPARING"

    return {
        "eta_seconds": eta_sec,
        "eta_minutes": round(eta_sec / 60.0, 1),
        "phase": phase,
        "distance_remaining_km": round(pickup_to_drop_km, 2),
        "traffic_factor": traffic_factor,
        "speed_kmh": round(speed_kmh, 1),
    }
