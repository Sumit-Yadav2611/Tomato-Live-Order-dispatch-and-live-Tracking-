"""End-to-end eval-contract smoke check against a running Tomato Live URL."""

from __future__ import annotations

import argparse
import hashlib
import hmac
import json
import time

import httpx


def sign(secret: str, raw: bytes) -> str:
    ts = int(time.time())
    digest = hmac.new(secret.encode(), f"{ts}.".encode() + raw, hashlib.sha256).hexdigest()
    return f"t={ts},v1={digest}"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--url", default="http://127.0.0.1:8000")
    parser.add_argument("--secret", default="whsec_aiopen_r2_test")
    args = parser.parse_args()

    with httpx.Client(base_url=args.url, timeout=15.0) as c:
        assert c.get("/health").status_code == 200
        assert c.get("/docs").status_code == 200

        actors = c.post(
            "/api/eval/actors",
            json={"riders": 2, "restaurants": 1, "customers": 1, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2},
        ).json()
        cust = actors["customers"][0]
        rest = actors["restaurants"][0]
        rider = actors["riders"][0]

        ord_r = c.post(
            "/api/orders",
            headers={"Authorization": f"Bearer {cust['token']}", "Idempotency-Key": f"smoke_{time.time()}"},
            json={"restaurant_id": rest["id"], "items": [{"name": "Biryani", "qty": 1, "price": 250}]},
        )
        assert ord_r.status_code == 201, ord_r.text
        order = ord_r.json()
        assert {"id", "status", "total"}.issubset(order.keys())

        raw = json.dumps({"id": f"evt_{order['id']}", "type": "payment.succeeded", "data": {"order_id": order["id"], "amount": order["total"]}}).encode()
        assert c.post("/api/payments/webhook", content=raw, headers={"Content-Type": "application/json", "X-Signature": sign(args.secret, raw)}).status_code == 200
        assert c.post(f"/api/orders/{order['id']}/status", headers={"Authorization": f"Bearer {rest['token']}"}, json={"status": "READY"}).status_code == 200

        time.sleep(0.3)
        offers = c.get(f"/api/riders/{rider['id']}/offers", headers={"Authorization": f"Bearer {rider['token']}"}).json()["offers"]
        if not offers:
            rider = actors["riders"][1]
            offers = c.get(f"/api/riders/{rider['id']}/offers", headers={"Authorization": f"Bearer {rider['token']}"}).json()["offers"]
        assert offers, "No dispatch offer generated"
        offer_id = offers[0]["offer_id"]
        assert c.post(f"/api/riders/{rider['id']}/offers/{offer_id}/accept", headers={"Authorization": f"Bearer {rider['token']}"}).status_code == 200

        ai = c.post("/api/support/ask", headers={"Authorization": f"Bearer {cust['token']}"}, json={"order_id": order["id"], "question": "Where is my order?"})
        assert ai.status_code == 200 and ai.json()["order_status"] == "READY"
        print("SMOKE CHECK PASSED:", order["id"], "->", ai.json()["answer"])


if __name__ == "__main__":
    main()
