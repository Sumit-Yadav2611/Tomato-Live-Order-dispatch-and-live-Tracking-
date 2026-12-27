"""Tests for M1: JWT auth, RBAC, input validation, unified error envelope, and eval hook flag."""

from __future__ import annotations

import httpx
import pytest

from app.main import create_app
from tests.conftest import make_settings, provision_actors


def _assert_error_envelope(body: dict, expected_code: str | None = None) -> None:
    assert "error" in body
    err = body["error"]
    assert "code" in err and "message" in err and "request_id" in err
    if expected_code:
        assert err["code"] == expected_code


@pytest.mark.asyncio
async def test_register_login_and_me(client: httpx.AsyncClient):
    reg = await client.post(
        "/api/auth/register",
        json={
            "email": "alice@test.live",
            "password": "password123",
            "role": "customer",
            "name": "Alice",
        },
    )
    assert reg.status_code == 201
    token = reg.json()["token"]

    me = await client.get("/api/auth/me", headers={"Authorization": f"Bearer {token}"})
    assert me.status_code == 200
    assert me.json()["role"] == "customer"

    bad = await client.post(
        "/api/auth/login",
        json={"email": "alice@test.live", "password": "wrongpassword"},
    )
    assert bad.status_code == 401
    _assert_error_envelope(bad.json(), "INVALID_CREDENTIALS")


@pytest.mark.asyncio
async def test_unauthenticated_and_rbac_forbidden(client: httpx.AsyncClient):
    actors = await provision_actors(client, riders=1, restaurants=1, customers=2)
    rest = actors["restaurants"][0]
    cust1, cust2 = actors["customers"]
    rider = actors["riders"][0]

    # Missing token -> 401 unified error
    unauth = await client.post("/api/orders", json={"restaurant_id": rest["id"], "total": 200})
    assert unauth.status_code == 401
    _assert_error_envelope(unauth.json(), "UNAUTHORIZED")

    # Rider cannot create an order -> 403
    forbidden = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"restaurant_id": rest["id"], "total": 200},
    )
    assert forbidden.status_code == 403
    _assert_error_envelope(forbidden.json(), "FORBIDDEN")

    # Customer 1 creates order; Customer 2 cannot view it -> 403
    created = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust1['token']}", "Idempotency-Key": "rbac-1"},
        json={"restaurant_id": rest["id"], "items": [{"name": "Dosa", "qty": 1, "price": 120}]},
    )
    assert created.status_code == 201
    oid = created.json()["id"]

    other = await client.get(
        f"/api/orders/{oid}",
        headers={"Authorization": f"Bearer {cust2['token']}"},
    )
    assert other.status_code == 403
    _assert_error_envelope(other.json(), "FORBIDDEN")


@pytest.mark.asyncio
async def test_validation_error_format_and_openapi(client: httpx.AsyncClient):
    actors = await provision_actors(client, riders=1, restaurants=1, customers=1)
    rider = actors["riders"][0]

    bad_loc = await client.post(
        f"/api/riders/{rider['id']}/location",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"lat": 999.0, "lng": 77.5},
    )
    assert bad_loc.status_code == 422
    _assert_error_envelope(bad_loc.json(), "VALIDATION_ERROR")

    docs = await client.get("/docs")
    assert docs.status_code == 200
    spec = await client.get("/openapi.json")
    assert spec.status_code == 200
    paths = spec.json()["paths"]
    for required in [
        "/api/orders",
        "/api/orders/{order_id}",
        "/api/orders/{order_id}/status",
        "/api/orders/{order_id}/track",
        "/api/riders/{rider_id}/location",
        "/api/riders/{rider_id}/offers",
        "/api/riders/{rider_id}/offers/{offer_id}/accept",
        "/api/payments/webhook",
        "/api/support/ask",
        "/api/eval/actors",
    ]:
        assert required in paths, f"Missing OpenAPI route: {required}"


@pytest.mark.asyncio
async def test_eval_hooks_respect_env_flag(tmp_path):
    settings = make_settings(tmp_path, enable_eval_hooks=False)
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
            resp = await c.post("/api/eval/actors", json={"riders": 1, "restaurants": 1, "customers": 1})
            assert resp.status_code == 404
            _assert_error_envelope(resp.json(), "NOT_FOUND")
