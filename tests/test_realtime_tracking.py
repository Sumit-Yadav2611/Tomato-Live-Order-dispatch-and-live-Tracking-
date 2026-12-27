"""Tests for M5: SSE realtime order tracking hub and live ETA updates."""

from __future__ import annotations

import asyncio

import httpx
import pytest

from tests.conftest import provision_actors, send_signed_payment


@pytest.mark.asyncio
async def test_realtime_hub_receives_status_and_location_eta_updates(
    client: httpx.AsyncClient, app_instance
):
    actors = await provision_actors(client, riders=1, restaurants=1, customers=1)
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]
    rider = actors["riders"][0]

    ord_resp = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "sse-1"},
        json={
            "restaurant_id": rest["id"],
            "total": 300.0,
            "delivery_location": {"lat": 12.9900, "lng": 77.6100},
        },
    )
    oid = ord_resp.json()["id"]

    # Subscribe directly to hub queue to assert live ordered events deterministically
    hub = app_instance.state.realtime_hub
    q = await hub.subscribe_order(oid)
    try:
        await send_signed_payment(client, oid, 300.0, event_id="evt_sse_1")
        ev1 = await asyncio.wait_for(q.get(), timeout=2.0)
        assert ev1["event"] == "status_changed"
        assert ev1["data"]["status"] == "ACCEPTED"

        await client.post(
            f"/api/orders/{oid}/status",
            headers={"Authorization": f"Bearer {rest['token']}"},
            json={"status": "READY"},
        )
        ev2 = await asyncio.wait_for(q.get(), timeout=2.0)
        assert ev2["event"] == "status_changed"
        assert ev2["data"]["status"] == "READY"

        ev3 = await asyncio.wait_for(q.get(), timeout=2.0)
        assert ev3["event"] == "offer_sent"

        await client.post(
            f"/api/riders/{rider['id']}/offers/{ev3['data']['offer_id']}/accept",
            headers={"Authorization": f"Bearer {rider['token']}"},
        )
        ev4 = await asyncio.wait_for(q.get(), timeout=2.0)
        assert ev4["event"] == "rider_assigned"
        assert ev4["data"]["rider_id"] == rider["id"]

        # Move rider closer -> rider_location event includes live ETA
        await client.post(
            f"/api/riders/{rider['id']}/location",
            headers={"Authorization": f"Bearer {rider['token']}"},
            json={"lat": 12.9800, "lng": 77.6020, "speed_kmh": 25.0},
        )
        ev5 = await asyncio.wait_for(q.get(), timeout=2.0)
        assert ev5["event"] == "rider_location"
        assert ev5["data"]["eta_seconds"] is not None
        assert ev5["data"]["eta_seconds"] > 0
    finally:
        await hub.unsubscribe_order(oid, q)


@pytest.mark.asyncio
async def test_sse_endpoint_streams_snapshot_for_terminal_order(client: httpx.AsyncClient):
    actors = await provision_actors(client, riders=1, restaurants=1, customers=1)
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    ord_resp = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "sse-term"},
        json={"restaurant_id": rest["id"], "total": 150.0},
    )
    oid = ord_resp.json()["id"]
    await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={"status": "CANCELLED", "reason": "Changed mind"},
    )

    async with client.stream(
        "GET",
        f"/api/orders/{oid}/track",
        headers={"Authorization": f"Bearer {cust['token']}"},
    ) as stream:
        assert stream.status_code == 200
        assert "text/event-stream" in stream.headers["content-type"]
        body = await stream.aread()
        text = body.decode("utf-8")
        assert "event: snapshot" in text
        assert '"status":"CANCELLED"' in text
