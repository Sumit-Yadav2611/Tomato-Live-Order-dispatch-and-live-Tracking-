"""Tests for M7: grounded tool-calling AI support and ops delay classification."""

from __future__ import annotations

import httpx
import pytest

from tests.conftest import provision_actors, send_signed_payment


@pytest.mark.asyncio
async def test_ai_support_grounded_answers_and_ops_delay_classification(client: httpx.AsyncClient):
    actors = await provision_actors(client, riders=0, restaurants=1, customers=1)
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]

    ord_resp = await client.post(
        "/api/orders",
        headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": "ai-1"},
        json={"restaurant_id": rest["id"], "total": 299.0},
    )
    oid = ord_resp.json()["id"]

    # Before payment: delay should be PAYMENT_PENDING and status MUST be PLACED
    ask1 = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={"order_id": oid, "question": "Where is my order and why is it late?"},
    )
    assert ask1.status_code == 200
    body1 = ask1.json()
    assert body1["grounded"] is True
    assert body1["order_status"] == "PLACED"
    assert "PLACED" in body1["answer"]
    assert body1["delay_classification"]["code"] == "PAYMENT_PENDING"
    tool_names = [t["tool"] for t in body1["tool_calls"]]
    assert "get_order_snapshot" in tool_names
    assert "classify_delay_reason" in tool_names

    # After payment + READY with 0 riders: delay should be NO_RIDERS_AVAILABLE
    await send_signed_payment(client, oid, 299.0, event_id="evt_ai_1")
    await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )
    ask2 = await client.post(
        "/api/support/ask",
        headers={"Authorization": f"Bearer {cust['token']}"},
        json={"order_id": oid, "question": "Why hasn't a rider been assigned yet?"},
    )
    assert ask2.status_code == 200
    body2 = ask2.json()
    assert body2["order_status"] == "READY"
    assert body2["delay_classification"]["code"] == "NO_RIDERS_AVAILABLE"

    ops_delays = await client.get("/api/ops/delays")
    assert ops_delays.status_code == 200
    assert ops_delays.json()["breakdown"].get("NO_RIDERS_AVAILABLE", 0) >= 1
