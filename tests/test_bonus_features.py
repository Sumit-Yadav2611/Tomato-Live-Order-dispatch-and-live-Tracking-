"""Tests for bonus features: route batching (2 orders), surge zones, and rate limiting."""

from __future__ import annotations

import asyncio

import httpx
import pytest

from app.main import create_app
from tests.conftest import make_settings, provision_actors, send_signed_payment


@pytest.mark.asyncio
async def test_route_batching_two_orders_to_one_rider(client: httpx.AsyncClient):
    actors = await provision_actors(client, riders=1, restaurants=1, customers=2, rider_capacity=2)
    rest = actors["restaurants"][0]
    c1, c2 = actors["customers"]
    rider = actors["riders"][0]

    # Create 2 orders from same restaurant heading in the same direction -> compatible batch!
    o1_r = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {c1['token']}", "Idempotency-Key": "batch-1"},
        json={
            "restaurant_id": rest["id"],
            "total": 200.0,
            "delivery_location": {"lat": 12.9800, "lng": 77.6000},
        },
    )
    o2_r = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {c2['token']}", "Idempotency-Key": "batch-2"},
        json={
            "restaurant_id": rest["id"],
            "total": 220.0,
            "delivery_location": {"lat": 12.9820, "lng": 77.6015},
        },
    )
    o1, o2 = o1_r.json()["id"], o2_r.json()["id"]

    await send_signed_payment(client, o1, 200.0, event_id="evt_b1")
    await client.post(f"/api/orders/{o1}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "READY"})
    await asyncio.sleep(0.15)
    offs1 = await client.get(f"/api/riders/{rider['id']}/offers", headers={"Authorization": f"Bearer {rider['token']}"})
    off1_id = offs1.json()["offers"][0]["offer_id"]
    acc1 = await client.post(
        f"/api/riders/{rider['id']}/offers/{off1_id}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert acc1.status_code == 200

    # Now make order 2 READY while rider holds order 1 (active_load=1 < capacity=2)
    await send_signed_payment(client, o2, 220.0, event_id="evt_b2")
    await client.post(f"/api/orders/{o2}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "READY"})
    await asyncio.sleep(0.15)
    offs2 = await client.get(f"/api/riders/{rider['id']}/offers", headers={"Authorization": f"Bearer {rider['token']}"})
    assert len(offs2.json()["offers"]) == 1
    assert offs2.json()["offers"][0]["batch_with_order_id"] == o1
    off2_id = offs2.json()["offers"][0]["offer_id"]
    acc2 = await client.post(
        f"/api/riders/{rider['id']}/offers/{off2_id}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert acc2.status_code == 200
    assert acc2.json()["is_batched"] is True
    assert acc2.json()["batch_id"] is not None

    batches = await client.get("/api/ops/batches")
    assert batches.status_code == 200
    assert batches.json()["batch_count"] == 1


@pytest.mark.asyncio
async def test_surge_multiplier_and_rate_limiting(tmp_path):
    settings = make_settings(tmp_path, rate_limit_requests_per_minute=25)
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
            actors = await provision_actors(c, riders=1, restaurants=1, customers=1)
            rest = actors["restaurants"][0]
            cust = actors["customers"][0]

            # Create 4 orders against 1 online rider -> surge multiplier > 1.0x!
            for i in range(4):
                r = await c.post(
                    "/api/orders",
                    headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": f"sg-{i}"},
                    json={"restaurant_id": rest["id"], "total": 100.0},
                )
                assert r.status_code == 201
            surge = await c.get("/api/ops/surge")
            assert surge.status_code == 200
            assert surge.json()["zones"][0]["multiplier"] >= 1.6

            # Exhaust remaining rate limit budget and assert 429 JSON error + header
            got_429 = False
            for _ in range(30):
                res = await c.get("/api/ops/surge")
                if res.status_code == 429:
                    got_429 = True
                    assert res.json()["error"]["code"] == "RATE_LIMITED"
                    assert "Retry-After" in res.headers
                    break
            assert got_429
