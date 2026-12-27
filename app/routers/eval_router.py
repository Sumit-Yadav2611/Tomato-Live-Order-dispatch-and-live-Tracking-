"""Evaluation test hook router gated by ENABLE_EVAL_HOOKS env flag."""

from __future__ import annotations

import math
import random
import time
import uuid

from fastapi import APIRouter, Request

from app.auth import create_access_token, hash_password
from app.errors import AppError
from app.models import EvalActorsRequest

router = APIRouter(prefix="/api/eval", tags=["Evaluation Hooks"])


def _jitter_coords(lat: float, lng: float, max_meters: float, rng: random.Random) -> tuple[float, float]:
    angle = rng.uniform(0.0, 2.0 * math.pi)
    dist_m = rng.uniform(20.0, max_meters)
    dlat = (dist_m * math.cos(angle)) / 111_320.0
    cos_lat = max(0.1, abs(math.cos(math.radians(lat))))
    dlng = (dist_m * math.sin(angle)) / (111_320.0 * cos_lat)
    return (round(lat + dlat, 6), round(lng + dlng, 6))


@router.post("/actors", summary="Provision riders, restaurants, and customers with JWT tokens")
async def create_eval_actors(payload: EvalActorsRequest, request: Request) -> dict:
    settings = request.app.state.settings
    if not settings.enable_eval_hooks:
        raise AppError(404, "NOT_FOUND", "Evaluation hooks are disabled")

    db = request.app.state.db
    location_store = request.app.state.location_store
    now = time.time()
    rng = random.Random()
    tag = uuid.uuid4().hex[:6]
    dummy_pw = hash_password(f"eval_{tag}")

    riders_out = []
    restaurants_out = []
    customers_out = []
    rider_seeds = []

    with db.write_tx() as conn:
        for i in range(payload.riders):
            rid = f"rider_{tag}_{i + 1}"
            name = f"Eval Rider {i + 1}"
            lat, lng = _jitter_coords(payload.near.lat, payload.near.lng, 800.0, rng)
            conn.execute(
                """
                INSERT INTO users (id, email, password_hash, role, name, created_at)
                VALUES (?, ?, ?, 'rider', ?, ?)
                """,
                (rid, f"{rid}@eval.tomato.live", dummy_pw, name, now),
            )
            conn.execute(
                """
                INSERT INTO riders (id, name, capacity, active_load, status, lat, lng, last_seen, created_at)
                VALUES (?, ?, ?, 0, 'ONLINE', ?, ?, ?, ?)
                """,
                (rid, name, payload.rider_capacity, lat, lng, now, now),
            )
            token = create_access_token(settings, rid, "rider", name=name)
            riders_out.append({"id": rid, "token": token, "capacity": payload.rider_capacity})
            rider_seeds.append((rid, lat, lng))

        for i in range(payload.restaurants):
            rest_id = f"rest_{tag}_{i + 1}"
            name = f"Eval Kitchen {i + 1}"
            lat, lng = _jitter_coords(payload.near.lat, payload.near.lng, 500.0, rng)
            conn.execute(
                """
                INSERT INTO users (id, email, password_hash, role, name, created_at)
                VALUES (?, ?, ?, 'restaurant', ?, ?)
                """,
                (rest_id, f"{rest_id}@eval.tomato.live", dummy_pw, name, now),
            )
            conn.execute(
                """
                INSERT INTO restaurants (id, name, lat, lng, avg_prep_seconds, is_open, created_at)
                VALUES (?, ?, ?, ?, 300, 1, ?)
                """,
                (rest_id, name, lat, lng, now),
            )
            token = create_access_token(settings, rest_id, "restaurant", name=name)
            restaurants_out.append({"id": rest_id, "token": token})

        for i in range(payload.customers):
            cid = f"cust_{tag}_{i + 1}"
            name = f"Eval Customer {i + 1}"
            conn.execute(
                """
                INSERT INTO users (id, email, password_hash, role, name, created_at)
                VALUES (?, ?, ?, 'customer', ?, ?)
                """,
                (cid, f"{cid}@eval.tomato.live", dummy_pw, name, now),
            )
            token = create_access_token(settings, cid, "customer", name=name)
            customers_out.append({"id": cid, "token": token})

    # Seed riders immediately in spatial index so evals work even before first explicit ping.
    for rid, lat, lng in rider_seeds:
        location_store.update_location(rid, lat, lng, ts=now, record_history=False)

    return {
        "riders": riders_out,
        "restaurants": restaurants_out,
        "customers": customers_out,
    }
