"""High-concurrency simulator: 100 moving riders and 200+ orders (G2).

Can run against a live HTTP server (`--url http://localhost:8000`) OR directly in-process
(`--in-process`) for instant CI/local verification.

Verifies:
- Zero double assignments across all orders
- Zero rider capacity violations
- Dispatch latency percentiles (P50 / P95 / P99)
- Batched route assignments & surge pricing telemetry
"""

from __future__ import annotations

import argparse
import asyncio
import hashlib
import hmac
import json
import logging
import math
import random
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

import httpx

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))


def sign_webhook(secret: str, raw_body: bytes) -> str:
    ts = int(time.time())
    sig = hmac.new(secret.encode("utf-8"), f"{ts}.".encode("utf-8") + raw_body, hashlib.sha256).hexdigest()
    return f"t={ts},v1={sig}"


async def run_simulation(
    client: httpx.AsyncClient,
    *,
    num_riders: int = 100,
    num_orders: int = 200,
    num_restaurants: int = 12,
    num_customers: int = 40,
    rider_capacity: int = 2,
    webhook_secret: str = "whsec_aiopen_r2_test",
) -> dict[str, Any]:
    t0 = time.perf_counter()
    center_lat, center_lng = 12.9716, 77.5946
    rng = random.Random(42)

    print(
        f"\n[Tomato Live Simulator] Provisioning {num_riders} riders (cap={rider_capacity}), "
        f"{num_restaurants} restaurants, {num_customers} customers..."
    )
    actors_resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": num_riders,
            "restaurants": num_restaurants,
            "customers": num_customers,
            "near": {"lat": center_lat, "lng": center_lng},
            "rider_capacity": rider_capacity,
        },
    )
    actors_resp.raise_for_status()
    actors = actors_resp.json()
    riders = actors["riders"]
    restaurants = actors["restaurants"]
    customers = actors["customers"]

    # Track moving coordinates per rider.
    rider_pos = {
        r["id"]: [
            center_lat + rng.uniform(-0.02, 0.02),
            center_lng + rng.uniform(-0.02, 0.02),
            rng.uniform(0.0, 2.0 * math.pi),
        ]
        for r in riders
    }
    rider_token = {r["id"]: r["token"] for r in riders}
    rest_token = {r["id"]: r["token"] for r in restaurants}
    cust_token = {c["id"]: c["token"] for c in customers}

    # Initial GPS spread
    await asyncio.gather(
        *[
            client.post(
                f"/api/riders/{r['id']}/location",
                headers={"Authorization": f"Bearer {r['token']}"},
                json={"lat": rider_pos[r["id"]][0], "lng": rider_pos[r["id"]][1], "speed_kmh": 24.0},
            )
            for r in riders
        ]
    )

    stats = {
        "orders_created": 0,
        "orders_paid": 0,
        "orders_ready": 0,
        "offers_accepted": 0,
        "orders_delivered": 0,
        "accept_conflicts": 0,
        "batched_offers_accepted": 0,
        "location_pings": num_riders,
        "order_owners": {},  # order_id -> rider_id
        "double_assignments": 0,
    }
    stop_riders = asyncio.Event()
    assign_lock = asyncio.Lock()
    sem = asyncio.Semaphore(25)

    async def rider_loop(rider: dict[str, Any]) -> None:
        rid = rider["id"]
        tok = rider_token[rid]
        headers = {"Authorization": f"Bearer {tok}"}
        active_assigned: list[str] = []

        while not stop_riders.is_set():
            # Move rider smoothly along heading.
            lat, lng, ang = rider_pos[rid]
            ang += rng.uniform(-0.25, 0.25)
            lat += math.cos(ang) * 0.0007
            lng += math.sin(ang) * 0.0007
            rider_pos[rid] = [lat, lng, ang]

            try:
                ping = await client.post(
                    f"/api/riders/{rid}/location",
                    headers=headers,
                    json={"lat": round(lat, 6), "lng": round(lng, 6), "speed_kmh": rng.uniform(18, 34)},
                )
                if ping.status_code == 200:
                    stats["location_pings"] += 1

                # Poll & accept offers if capacity remains.
                if len(active_assigned) < rider_capacity:
                    offs = await client.get(f"/api/riders/{rid}/offers", headers=headers)
                    if offs.status_code == 200:
                        for offer in offs.json().get("offers", []):
                            acc = await client.post(
                                f"/api/riders/{rid}/offers/{offer['offer_id']}/accept",
                                headers=headers,
                            )
                            if acc.status_code == 200:
                                body = acc.json()
                                oid = body["order_id"]
                                async with assign_lock:
                                    prev = stats["order_owners"].get(oid)
                                    if prev is not None and prev != rid:
                                        stats["double_assignments"] += 1
                                    stats["order_owners"][oid] = rid
                                    stats["offers_accepted"] += 1
                                    if body.get("is_batched"):
                                        stats["batched_offers_accepted"] += 1
                                active_assigned.append(oid)
                            elif acc.status_code == 409:
                                stats["accept_conflicts"] += 1

                # Progress active orders through PICKED_UP -> DELIVERED quickly.
                still_active: list[str] = []
                for oid in active_assigned:
                    pu = await client.post(
                        f"/api/orders/{oid}/status",
                        headers=headers,
                        json={"status": "PICKED_UP"},
                    )
                    if pu.status_code == 200:
                        dl = await client.post(
                            f"/api/orders/{oid}/status",
                            headers=headers,
                            json={"status": "DELIVERED"},
                        )
                        if dl.status_code == 200:
                            stats["orders_delivered"] += 1
                        else:
                            still_active.append(oid)
                    elif pu.status_code == 409:
                        dl = await client.post(
                            f"/api/orders/{oid}/status",
                            headers=headers,
                            json={"status": "DELIVERED"},
                        )
                        if dl.status_code == 200:
                            stats["orders_delivered"] += 1
                active_assigned = still_active
            except httpx.HTTPError:
                pass

            await asyncio.sleep(0.18)

    rider_tasks = [asyncio.create_task(rider_loop(r)) for r in riders]

    async def create_and_ready_order(idx: int) -> None:
        async with sem:
            rest = restaurants[idx % len(restaurants)]
            cust = customers[idx % len(customers)]
            total = round(rng.uniform(150.0, 650.0), 2)
            resp = await client.post(
                "/api/orders",
                headers={
                    "Authorization": f"Bearer {cust_token[cust['id']]}",
                    "Idempotency-Key": f"sim_ord_{int(t0 * 1000)}_{idx}",
                },
                json={
                    "restaurant_id": rest["id"],
                    "items": [{"name": f"Combo #{idx % 7 + 1}", "qty": 1, "price": total}],
                    "delivery_location": {
                        "lat": center_lat + rng.uniform(-0.025, 0.025),
                        "lng": center_lng + rng.uniform(-0.025, 0.025),
                    },
                },
            )
            if resp.status_code != 201:
                return
            ord_json = resp.json()
            oid = ord_json["id"]
            stats["orders_created"] += 1

            raw = json.dumps(
                {
                    "id": f"sim_evt_{oid}",
                    "type": "payment.succeeded",
                    "data": {"order_id": oid, "amount": ord_json["total"]},
                }
            ).encode("utf-8")
            pay = await client.post(
                "/api/payments/webhook",
                content=raw,
                headers={
                    "Content-Type": "application/json",
                    "X-Signature": sign_webhook(webhook_secret, raw),
                },
            )
            if pay.status_code == 200:
                stats["orders_paid"] += 1

            ready = await client.post(
                f"/api/orders/{oid}/status",
                headers={"Authorization": f"Bearer {rest_token[rest['id']]}"},
                json={"status": "READY"},
            )
            if ready.status_code == 200:
                stats["orders_ready"] += 1

    print(f"[Tomato Live Simulator] Firing {num_orders} orders concurrently...")
    await asyncio.gather(*[create_and_ready_order(i) for i in range(num_orders)])

    # Wait until all orders are delivered (or safety timeout).
    deadline = time.time() + 45.0
    while stats["orders_delivered"] < stats["orders_ready"] and time.time() < deadline:
        await asyncio.sleep(0.4)

    stop_riders.set()
    await asyncio.gather(*rider_tasks, return_exceptions=True)

    metrics = (await client.get("/api/ops/metrics")).json()
    elapsed = round(time.perf_counter() - t0, 2)
    dup_db = metrics["invariants"]["duplicate_assignments_in_db"]
    cap_db = metrics["invariants"]["capacity_violations_in_db"]

    print("\n================ SIMULATION REPORT ================")
    print(f"Elapsed time            : {elapsed}s")
    print(f"Riders / Capacity       : {num_riders} riders x cap {rider_capacity}")
    print(f"Orders created / paid   : {stats['orders_created']} / {stats['orders_paid']}")
    print(f"Orders ready / delivered: {stats['orders_ready']} / {stats['orders_delivered']}")
    print(f"Offers accepted         : {stats['offers_accepted']} (409 conflicts safely blocked: {stats['accept_conflicts']})")
    print(f"Batched assignments     : {stats['batched_offers_accepted']} ({metrics['batch_rate_pct']}%)")
    print(f"Location pings ingested : {stats['location_pings']}")
    print(f"Dispatch latency        : P50={metrics['dispatch_latency_ms']['p50']}ms | P95={metrics['dispatch_latency_ms']['p95']}ms | P99={metrics['dispatch_latency_ms']['p99']}ms")
    print(f"Location ingest latency : P50={metrics['location_ingest_ms']['p50']}ms | P95={metrics['location_ingest_ms']['p95']}ms")
    print(f"Double assignments (DB) : {dup_db}  {'PASS' if dup_db == 0 and stats['double_assignments'] == 0 else 'FAIL'}")
    print(f"Capacity violations (DB): {cap_db}  {'PASS' if cap_db == 0 else 'FAIL'}")
    print("===================================================\n")

    assert dup_db == 0 and stats["double_assignments"] == 0, "Double assignment detected!"
    assert cap_db == 0, "Capacity violation detected!"
    return {"stats": stats, "metrics": metrics, "elapsed_seconds": elapsed}


async def main() -> None:
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("tomato_live").setLevel(logging.WARNING)
    parser = argparse.ArgumentParser(description="Tomato Live 100-rider / 200-order simulator")
    parser.add_argument("--url", default="http://127.0.0.1:8000", help="Target server base URL")
    parser.add_argument("--in-process", action="store_true", help="Run directly against FastAPI ASGI app")
    parser.add_argument("--riders", type=int, default=100)
    parser.add_argument("--orders", type=int, default=200)
    parser.add_argument("--webhook-secret", default="whsec_aiopen_r2_test")
    args = parser.parse_args()

    if args.in_process:
        from app.config import Settings
        from app.main import create_app

        with tempfile.TemporaryDirectory() as tmp:
            cfg = Settings(
                db_path=str(Path(tmp) / "sim.db"),
                webhook_secret=args.webhook_secret,
                enable_eval_hooks=True,
                dispatch_workers=6,
                rate_limit_requests_per_minute=200_000,
                rate_limit_location_per_minute=200_000,
                offer_sweeper_interval_seconds=0.5,
            )
            app = create_app(cfg)
            async with app.router.lifespan_context(app):
                transport = httpx.ASGITransport(app=app)
                async with httpx.AsyncClient(transport=transport, base_url="http://sim", timeout=30.0) as client:
                    await run_simulation(
                        client,
                        num_riders=args.riders,
                        num_orders=args.orders,
                        webhook_secret=args.webhook_secret,
                    )
    else:
        async with httpx.AsyncClient(base_url=args.url, timeout=30.0) as client:
            await run_simulation(
                client,
                num_riders=args.riders,
                num_orders=args.orders,
                webhook_secret=args.webhook_secret,
            )


if __name__ == "__main__":
    asyncio.run(main())
