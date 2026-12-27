"""Tests for M2: strict order state machine and idempotent creation under concurrency."""

from __future__ import annotations

import asyncio

import httpx
import pytest

from tests.conftest import provision_actors, send_signed_payment


@pytest.mark.asyncio
async def test_parallel_idempotent_order_creation(client: httpx.AsyncClient):
    actors = await provision_actors(client, riders=1, restaurants=1, customers=1)
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    payload = {
        "restaurant_id": rest["id"],
        "items": [{"name": "Paneer Tikka", "qty": 2, "price": 250}],
    }
    headers = {
        "Authorization": f"Bearer {cust['token']}",
        "Idempotency-Key": "idem-concurrent-001",
    }
    responses = await asyncio.gather(
        *[client.post("/api/orders", headers=headers, json=payload) for _ in range(20)]
    )
    assert all(r.status_code == 201 for r in responses)
    ids = {r.json()["id"] for r in responses}
    assert len(ids) == 1, f"Duplicate orders created: {ids}"
    assert responses[0].json()["total"] == 500.0
    replays = sum(1 for r in responses if r.headers.get("X-Idempotent-Replay") == "true")
    assert replays == 19

    # Reusing key with different payload -> 409 conflict
    conflict = await client.post(
        "/api/orders",
        headers=headers,
        json={"restaurant_id": rest["id"], "items": [{"name": "Naan", "qty": 1, "price": 60}]},
    )
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "IDEMPOTENCY_KEY_REUSED"


@pytest.mark.asyncio
async def test_order_state_machine_enforces_legal_transitions_and_payment_gate(client: httpx.AsyncClient):
    actors = await provision_actors(client, riders=1, restaurants=1, customers=1)
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]
    rider = actors["riders"][0]

    created = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "sm-1"},
        json={"restaurant_id": rest["id"], "items": [{"name": "Thali", "qty": 1, "price": 220}]},
    )
    assert created.status_code == 201
    oid = created.json()["id"]
    total = created.json()["total"]
    assert created.json()["status"] == "PLACED"

    # Cannot jump PLACED -> DELIVERED
    jump = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"status": "DELIVERED"},
    )
    assert jump.status_code in {403, 409}

    # Cannot accept BEFORE payment succeeds (M6)
    unpaid = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "ACCEPTED"},
    )
    assert unpaid.status_code == 409
    assert unpaid.json()["error"]["code"] == "PAYMENT_REQUIRED"

    # Cannot jump PLACED -> READY
    skip_ready = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )
    assert skip_ready.status_code == 409
    assert skip_ready.json()["error"]["code"] == "INVALID_STATE_TRANSITION"

    # Payment webhook auto-accepts order
    pay = await send_signed_payment(client, oid, total, event_id="evt_sm_pay_1")
    assert pay.status_code == 200
    assert pay.json()["auto_accepted"] is True

    # Restaurant marks ACCEPTED -> READY
    ready = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )
    assert ready.status_code == 200
    assert ready.json()["status"] == "READY"

    # Wait briefly for async dispatch worker to offer order to rider
    await asyncio.sleep(0.15)
    offers = await client.get(
        f"/api/riders/{rider['id']}/offers",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert offers.status_code == 200
    assert len(offers.json()["offers"]) == 1
    offer_id = offers.json()["offers"][0]["offer_id"]

    acc = await client.post(
        f"/api/riders/{rider['id']}/offers/{offer_id}/accept",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert acc.status_code == 200

    # Rider marks PICKED_UP -> DELIVERED
    pu = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"status": "PICKED_UP"},
    )
    assert pu.status_code == 200
    assert pu.json()["status"] == "PICKED_UP"

    # Cannot cancel after PICKED_UP
    cancel_late = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={"status": "CANCELLED"},
    )
    assert cancel_late.status_code == 409
    assert cancel_late.json()["error"]["code"] == "INVALID_STATE_TRANSITION"

    deliv = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rider['token']}"},
        json={"status": "DELIVERED"},
    )
    assert deliv.status_code == 200
    assert deliv.json()["status"] == "DELIVERED"
    assert deliv.json()["eta_seconds"] == 0

    # Terminal state cannot transition again
    after = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )
    assert after.status_code == 409
