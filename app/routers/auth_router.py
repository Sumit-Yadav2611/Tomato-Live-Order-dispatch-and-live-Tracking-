"""Authentication routes: register, login, and profile."""

from __future__ import annotations

import time
import uuid

from fastapi import APIRouter, Depends, Request

from app.auth import (
    Actor,
    create_access_token,
    get_current_actor,
    hash_password,
    verify_password,
)
from app.errors import AppError
from app.models import LoginRequest, RegisterRequest

router = APIRouter(prefix="/api/auth", tags=["Auth"])

PREFIX_BY_ROLE = {
    "customer": "cust",
    "restaurant": "rest",
    "rider": "rider",
    "admin": "admin",
}


@router.post("/register", status_code=201, summary="Register a user and issue a JWT")
async def register(payload: RegisterRequest, request: Request) -> dict:
    db = request.app.state.db
    settings = request.app.state.settings
    location_store = request.app.state.location_store

    actor_id = f"{PREFIX_BY_ROLE[payload.role]}_{uuid.uuid4().hex[:10]}"
    now = time.time()
    pw_hash = hash_password(payload.password)
    name = payload.name or f"{payload.role.title()} {actor_id[-4:]}"
    email = payload.email.strip().lower()

    existing = db.fetch_one("SELECT id FROM users WHERE email = ?", (email,))
    if existing is not None:
        raise AppError(409, "EMAIL_ALREADY_EXISTS", f"Account with email '{email}' already exists")

    with db.write_tx() as conn:
        conn.execute(
            """
            INSERT INTO users (id, email, password_hash, role, name, created_at)
            VALUES (?, ?, ?, ?, ?, ?)
            """,
            (actor_id, email, pw_hash, payload.role, name, now),
        )
        if payload.role == "restaurant":
            conn.execute(
                """
                INSERT INTO restaurants (id, name, lat, lng, avg_prep_seconds, is_open, created_at)
                VALUES (?, ?, ?, ?, 360, 1, ?)
                """,
                (
                    actor_id,
                    name,
                    payload.lat if payload.lat is not None else 12.9716,
                    payload.lng if payload.lng is not None else 77.5946,
                    now,
                ),
            )
        elif payload.role == "rider":
            lat = payload.lat
            lng = payload.lng
            status = "ONLINE" if (lat is not None and lng is not None) else "OFFLINE"
            last_seen = now if status == "ONLINE" else None
            conn.execute(
                """
                INSERT INTO riders (id, name, capacity, active_load, status, lat, lng, last_seen, created_at)
                VALUES (?, ?, ?, 0, ?, ?, ?, ?, ?)
                """,
                (actor_id, name, payload.capacity, status, lat, lng, last_seen, now),
            )

    if payload.role == "rider" and payload.lat is not None and payload.lng is not None:
        location_store.update_location(actor_id, payload.lat, payload.lng, ts=now, record_history=False)

    token = create_access_token(settings, actor_id, payload.role, name=name)
    return {
        "id": actor_id,
        "email": email,
        "role": payload.role,
        "name": name,
        "token": token,
    }


@router.post("/login", summary="Authenticate with email/password and get a JWT")
async def login(payload: LoginRequest, request: Request) -> dict:
    db = request.app.state.db
    settings = request.app.state.settings
    email = payload.email.strip().lower()

    user = db.fetch_one("SELECT * FROM users WHERE email = ?", (email,))
    if user is None or not verify_password(payload.password, user["password_hash"]):
        raise AppError(401, "INVALID_CREDENTIALS", "Invalid email or password")

    token = create_access_token(settings, user["id"], user["role"], name=user["name"])
    return {
        "id": user["id"],
        "email": user["email"],
        "role": user["role"],
        "name": user["name"],
        "token": token,
    }


@router.get("/me", summary="Get the authenticated actor profile")
async def me(actor: Actor = Depends(get_current_actor)) -> dict:
    return {"id": actor.id, "role": actor.role, "name": actor.name}
