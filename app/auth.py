"""JWT authentication, password hashing, and role-based access control."""

from __future__ import annotations

import hashlib
import hmac
import secrets
import time
from dataclasses import dataclass
from typing import Callable

import jwt
from fastapi import Depends, Query, Request

from app.config import Settings
from app.errors import AppError

VALID_ROLES = {"customer", "restaurant", "rider", "admin"}


@dataclass(frozen=True)
class Actor:
    id: str
    role: str
    name: str = ""


def hash_password(password: str) -> str:
    salt = secrets.token_hex(16)
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 120_000)
    return f"{salt}${digest.hex()}"


def verify_password(password: str, stored_hash: str) -> bool:
    try:
        salt, expected_hex = stored_hash.split("$", 1)
    except ValueError:
        return False
    digest = hashlib.pbkdf2_hmac("sha256", password.encode("utf-8"), salt.encode("utf-8"), 120_000)
    return hmac.compare_digest(digest.hex(), expected_hex)


def create_access_token(
    settings: Settings,
    actor_id: str,
    role: str,
    name: str = "",
    expires_hours: int | None = None,
) -> str:
    if role not in VALID_ROLES:
        raise ValueError(f"Unsupported role: {role}")
    now = int(time.time())
    exp = now + (expires_hours or settings.jwt_expire_hours) * 3600
    payload = {
        "sub": actor_id,
        "role": role,
        "name": name,
        "iat": now,
        "exp": exp,
    }
    return jwt.encode(payload, settings.jwt_secret, algorithm=settings.jwt_algorithm)


def decode_access_token(settings: Settings, token: str) -> Actor:
    try:
        payload = jwt.decode(
            token,
            settings.jwt_secret,
            algorithms=[settings.jwt_algorithm],
            options={"require": ["sub", "role", "exp"]},
        )
    except jwt.ExpiredSignatureError as exc:
        raise AppError(401, "TOKEN_EXPIRED", "Authentication token has expired") from exc
    except jwt.InvalidTokenError as exc:
        raise AppError(401, "INVALID_TOKEN", "Invalid authentication token") from exc

    role = str(payload.get("role", ""))
    if role not in VALID_ROLES:
        raise AppError(401, "INVALID_TOKEN", "Token contains an invalid role")
    return Actor(
        id=str(payload["sub"]),
        role=role,
        name=str(payload.get("name", "")),
    )


def _extract_bearer_token(request: Request, query_token: str | None = None) -> str:
    auth_header = request.headers.get("Authorization", "")
    if auth_header:
        parts = auth_header.split(" ", 1)
        if len(parts) == 2 and parts[0].lower() == "bearer" and parts[1].strip():
            return parts[1].strip()
        raise AppError(
            401,
            "INVALID_AUTH_HEADER",
            "Authorization header must follow 'Bearer <token>' format",
        )
    if query_token:
        return query_token.strip()
    raise AppError(401, "UNAUTHORIZED", "Authentication token is required")


async def get_current_actor(
    request: Request,
    token: str | None = Query(default=None, include_in_schema=False),
) -> Actor:
    settings: Settings = request.app.state.settings
    raw_token = _extract_bearer_token(request, query_token=token)
    actor = decode_access_token(settings, raw_token)
    request.state.actor = actor
    return actor


def require_roles(*allowed_roles: str) -> Callable:
    async def _dependency(actor: Actor = Depends(get_current_actor)) -> Actor:
        if actor.role not in allowed_roles:
            raise AppError(
                403,
                "FORBIDDEN",
                f"Role '{actor.role}' is not authorized for this action",
                details={"allowed_roles": list(allowed_roles)},
            )
        return actor

    return _dependency


def try_get_actor_from_header(request: Request) -> Actor | None:
    """Best-effort actor extraction for rate limiting & logging (never raises)."""
    settings: Settings = request.app.state.settings
    auth_header = request.headers.get("Authorization", "")
    if not auth_header:
        return None
    parts = auth_header.split(" ", 1)
    if len(parts) != 2 or parts[0].lower() != "bearer":
        return None
    try:
        return decode_access_token(settings, parts[1].strip())
    except AppError:
        return None
