"""Integration tests for M4 & G1: dispatch races, capacity limits, timeout cascade, zero double-assignment."""

from __future__ import annotations

import asyncio
import time
import uuid

import httpx
import pytest

from app.main import create_app
from tests.conftest import make_settings, provision_actors, send_signed_payment


async def _create_ready_order(client, rest, cust, total=250.0, key_suffix=""):
    resp = await client.post(
        "/api/orders",
        headers={
            "Authorization": f"Bearer {cust['token']}",
            "Idempotency-Key": f"disp-{key_suffix or uuid.uuid4().hex}",
        },
        json={
            "restaurant_id": rest["id"],
            "items": [{"name": "Burger", "qty": 1, "price": total}],
        },
    )
    assert resp.status_code == 201
    oid = resp.json()["id"]
    pay = await send_signed_payment(client, oid, total, event_id=f"evt_{oid}")
    assert pay.status_code == 200
    ready = await client.post(
        f"/api/orders/{oid}/status",
        headers={"Authorization": f"Bearer {rest['token']}"},
        json={"status": "READY"},
    )
    assert ready.status_code == 200
    return oid


@pytest.mark.asyncio
async def test_parallel_accept_race_zero_double_assignment(client: httpx.AsyncClient, app_instance):
    actors = await provision_actors(client, riders=5, restaurants=1, customers=1, rider_capacity=2)
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]
    riders = actors["riders"]

    oid = await _create_ready_order(client, rest, cust, key_suffix="race-1")
    await asyncio.sleep(0.15)

    # Find which rider received the offer, then ALSO inject competing offers directly in DB
    # to simulate an extreme race where multiple riders hold offers and click Accept simultaneously.
    db = app_instance.state.db
    now = time.time()
    competing_offers = []
    existing = db.fetch_all("SELECT id, rider_id FROM dispatch_offers WHERE order_id = ?", (oid,))
    assert len(existing) == 1
    competing_offers.append((existing[0]["rider_id"], existing[0]["id"]))

    with db.write_tx() as conn:
        for r in riders:
            if r["id"] == existing[0]["rider_id"]:
                continue
            off_id = f"off_race_{uuid.uuid4().hex[:8]}"
            conn.execute(
                """
                INSERT INTO dispatch_offers (
                    id, order_id, rider_id, status, distance_km, score, offered_at, expires_at
                ) VALUES (?, ?, ?, 'PENDING', 0.5, 0.5, ?, ?)
                """,
                (off_id, oid, r["id"], now, now + 30.0),
            )
            competing_offers.append((r["id"], off_id))

    token_map = {r["id"]: r["token"] for r in riders}
    results = await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{rid}/offers/{off_id}/accept",
                headers={"Authorization": f"Bearer {token_map[rid]}"},
            )
            for rid, off_id in competing_offers
        ]
    )
    winners = [r for r in results if r.status_code == 200]
    losers = [r for r in results if r.status_code == 409]
    assert len(winners) == 1, f"Expected exactly 1 winner, got {len(winners)}"
    assert len(losers) == len(competing_offers) - 1

    # Verify DB-level invariant directly
    accepted_count = db.fetch_one(
        "SELECT COUNT(*) AS cnt FROM dispatch_offers WHERE order_id = ? AND status = 'ACCEPTED'",
        (oid,),
    )["cnt"]
    assert accepted_count == 1


@pytest.mark.asyncio
async def test_rider_capacity_never_exceeded_under_concurrency(client: httpx.AsyncClient, app_instance):
    actors = await provision_actors(client, riders=1, restaurants=1, customers=1, rider_capacity=2)
    rest = actors["restaurants"][0]
    cust = actors["customers"][0]
    rider = actors["riders"][0]

    order_ids = [await _create_ready_order(client, rest, cust, key_suffix=f"cap-{i}") for i in range(5)]
    await asyncio.sleep(0.2)

    # Ensure rider has pending offers for all 5 orders to stress-test atomic capacity guard.
    db = app_instance.state.db
    now = time.time()
    offer_pairs = []
    with db.write_tx() as conn:
        for oid in order_ids:
            row = conn.execute(
                "SELECT id FROM dispatch_offers WHERE order_id = ? AND rider_id = ?",
                (oid, rider["id"]),
            ).fetchone()
            if row:
                offer_pairs.append((oid, row["id"]))
            else:
                off_id = f"off_cap_{uuid.uuid4().hex[:8]}"
                conn.execute(
                    """
                    INSERT INTO dispatch_offers (
                        id, order_id, rider_id, status, distance_km, score, offered_at, expires_at
                    ) VALUES (?, ?, ?, 'PENDING', 0.3, 0.3, ?, ?)
                    """,
                    (off_id, oid, rider["id"], now, now + 30.0),
                )
                offer_pairs.append((oid, off_id))

    responses = await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{rider['id']}/offers/{off_id}/accept",
                headers={"Authorization": f"Bearer {rider['token']}"},
            )
            for _, off_id in offer_pairs
        ]
    )
    ok = [r for r in responses if r.status_code == 200]
    blocked = [r for r in responses if r.status_code == 409]
    assert len(ok) == 2
    assert len(blocked) == 3
    assert all(r.json()["error"]["code"] == "RIDER_AT_CAPACITY" for r in blocked)

    rider_state = await client.get(
        f"/api/riders/{rider['id']}",
        headers={"Authorization": f"Bearer {rider['token']}"},
    )
    assert rider_state.json()["active_load"] == 2
    assert rider_state.json()["capacity"] == 2


@pytest.mark.asyncio
async def test_offer_timeout_rejects_late_accept_and_reassigns_next_rider(tmp_path):
    settings = make_settings(
        tmp_path,
        offer_timeout_seconds=0.4,
        offer_sweeper_interval_seconds=0.1,
    )
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
            actors = await provision_actors(c, riders=2, restaurants=1, customers=1, rider_capacity=2)
            rest = actors["restaurants"][0]
            cust = actors["customers"][0]
            r1, r2 = actors["riders"]

            # Put r1 right next to restaurant, r2 slightly farther
            rest_row = app.state.db.fetch_one("SELECT lat, lng FROM restaurants WHERE id = ?", (rest["id"],))
            await c.post(
                f"/api/riders/{r1['id']}/location",
                headers={"Authorization": f"Bearer {r1['token']}"},
                json={"lat": rest_row["lat"] + 0.0005, "lng": rest_row["lng"]},
            )
            await c.post(
                f"/api/riders/{r2['id']}/location",
                headers={"Authorization": f"Bearer {r2['token']}"},
                json={"lat": rest_row["lat"] + 0.006, "lng": rest_row["lng"]},
            )

            oid = await _create_ready_order(c, rest, cust, key_suffix="timeout-1")
            await asyncio.sleep(0.15)

            offers1 = await c.get(f"/api/riders/{r1['id']}/offers", headers={"Authorization": f"Bearer {r1['token']}"})
            assert len(offers1.json()["offers"]) == 1
            first_offer_id = offers1.json()["offers"][0]["offer_id"]

            # Wait past timeout so sweeper expires r1's offer and cascades to r2
            await asyncio.sleep(0.55)

            late_accept = await c.post(
                f"/api/riders/{r1['id']}/offers/{first_offer_id}/accept",
                headers={"Authorization": f"Bearer {r1['token']}"},
            )
            assert late_accept.status_code == 409
            assert late_accept.json()["error"]["code"] == "OFFER_EXPIRED"

            offers2 = await c.get(f"/api/riders/{r2['id']}/offers", headers={"Authorization": f"Bearer {r2['token']}"})
            assert len(offers2.json()["offers"]) == 1
            second_offer_id = offers2.json()["offers"][0]["offer_id"]
            assert offers2.json()["offers"][0]["order_id"] == oid

            acc2 = await c.post(
                f"/api/riders/{r2['id']}/offers/{second_offer_id}/accept",
                headers={"Authorization": f"Bearer {r2['token']}"},
            )
            assert acc2.status_code == 200
            assert acc2.json()["rider_id"] == r2["id"]
