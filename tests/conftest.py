"""Shared pytest fixtures spinning up isolated Tomato Live app instances."""

from __future__ import annotations

import json
import sys
from pathlib import Path

import httpx
import pytest
import pytest_asyncio

ROOT = Path(__file__).resolve().parent.parent
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.config import Settings
from app.main import create_app
from app.payments import sign_webhook_payload

TEST_WEBHOOK_SECRET = "whsec_aiopen_r2_test"


def make_settings(tmp_path: Path, **overrides) -> Settings:
    defaults = dict(
        db_path=str(tmp_path / "test.db"),
        jwt_secret="test_jwt_secret_key_for_pytest_32b",
        webhook_secret=TEST_WEBHOOK_SECRET,
        enable_eval_hooks=True,
        demo_dashboard_enabled=True,
        offer_timeout_seconds=30.0,
        rider_offline_seconds=60.0,
        dispatch_workers=4,
        offer_sweeper_interval_seconds=0.1,
        location_flush_interval_seconds=0.2,
        offline_reaper_interval_seconds=0.5,
        rate_limit_enabled=True,
        rate_limit_requests_per_minute=5000,
        rate_limit_location_per_minute=10000,
        rate_limit_support_per_minute=500,
    )
    defaults.update(overrides)
    return Settings(**defaults)


@pytest_asyncio.fixture
async def app_instance(tmp_path: Path):
    settings = make_settings(tmp_path)
    app = create_app(settings)
    async with app.router.lifespan_context(app):
        yield app


@pytest_asyncio.fixture
async def client(app_instance):
    transport = httpx.ASGITransport(app=app_instance)
    async with httpx.AsyncClient(transport=transport, base_url="http://testserver") as c:
        yield c


async def provision_actors(
    client: httpx.AsyncClient,
    *,
    riders: int = 3,
    restaurants: int = 1,
    customers: int = 2,
    near: dict | None = None,
    rider_capacity: int = 2,
) -> dict:
    resp = await client.post(
        "/api/eval/actors",
        json={
            "riders": riders,
            "restaurants": restaurants,
            "customers": customers,
            "near": near or {"lat": 12.9716, "lng": 77.5946},
            "rider_capacity": rider_capacity,
        },
    )
    assert resp.status_code == 200, resp.text
    return resp.json()


async def send_signed_payment(
    client: httpx.AsyncClient,
    order_id: str,
    amount: float,
    *,
    event_id: str,
    event_type: str = "payment.succeeded",
    secret: str = TEST_WEBHOOK_SECRET,
    timestamp: int | None = None,
) -> httpx.Response:
    raw = json.dumps(
        {
            "id": event_id,
            "type": event_type,
            "data": {"order_id": order_id, "amount": amount},
        }
    ).encode("utf-8")
    sig = sign_webhook_payload(secret, raw, timestamp=timestamp)
    return await client.post(
        "/api/payments/webhook",
        content=raw,
        headers={"Content-Type": "application/json", "X-Signature": sig},
    )
