"""Tests for M6: HMAC-SHA256 webhook verification, replay protection, and idempotency."""

from __future__ import annotations

import json
import time

import httpx
import pytest

from tests.conftest import TEST_WEBHOOK_SECRET, provision_actors, send_signed_payment


@pytest.mark.asyncio
async def test_webhook_rejects_forged_missing_stale_and_wrong_amount(client: httpx.AsyncClient):
    actors = await provision_actors(client, riders=1, restaurants=1, customers=1)
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    ord_resp = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "pay-1"},
        json={"restaurant_id": rest["id"], "total": 350.0},
    )
    oid = ord_resp.json()["id"]

    # Missing signature
    raw = json.dumps({"id": "evt_missing", "type": "payment.succeeded", "data": {"order_id": oid, "amount": 350.0}}).encode()
    miss = await client.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json"})
    assert miss.status_code == 401

    # Forged signature (wrong secret)
    forged = await send_signed_payment(
        client, oid, 350.0, event_id="evt_forged", secret="wrong_secret"
    )
    assert forged.status_code == 401
    assert forged.json()["error"]["code"] == "INVALID_WEBHOOK_SIGNATURE"

    # Expired timestamp (>300s old)
    stale = await send_signed_payment(
        client, oid, 350.0, event_id="evt_stale", timestamp=int(time.time()) - 600
    )
    assert stale.status_code == 401
    assert stale.json()["error"]["code"] == "WEBHOOK_TIMESTAMP_OUT_OF_RANGE"

    # Wrong amount with valid signature
    bad_amt = await send_signed_payment(client, oid, 99.0, event_id="evt_bad_amt")
    assert bad_amt.status_code == 400
    assert bad_amt.json()["error"]["code"] == "PAYMENT_AMOUNT_MISMATCH"

    # Order must still be PLACED / PENDING after all rejected webhooks
    order = await client.get(f"/api/orders/{oid}", headers={"Authorization": f"Bearer {cust['token']}"})
    assert order.json()["status"] == "PLACED"
    assert order.json()["payment_status"] == "PENDING"


@pytest.mark.asyncio
async def test_webhook_valid_and_idempotent_replay(client: httpx.AsyncClient):
    actors = await provision_actors(client, riders=1, restaurants=1, customers=1)
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    ord_resp = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "pay-2"},
        json={"restaurant_id": rest["id"], "total": 420.5},
    )
    oid = ord_resp.json()["id"]

    first = await send_signed_payment(client, oid, 420.5, event_id="evt_ok_1")
    assert first.status_code == 200
    assert first.json()["status"] == "processed"
    assert first.json()["auto_accepted"] is True

    # Exact replay -> 200 already_processed, no duplicate side effects
    replay = await send_signed_payment(client, oid, 420.5, event_id="evt_ok_1")
    assert replay.status_code == 200
    assert replay.json()["status"] == "already_processed"
    assert replay.json()["auto_accepted"] is False

    order = await client.get(f"/api/orders/{oid}", headers={"Authorization": f"Bearer {cust['token']}"})
    assert order.json()["status"] == "ACCEPTED"
    assert order.json()["payment_status"] == "PAID"
    # Verify only ONE PAYMENT_SUCCEEDED timeline event
    pay_events = [e for e in order.json()["timeline"] if e["event_type"] == "PAYMENT_SUCCEEDED"]
    assert len(pay_events) == 1
