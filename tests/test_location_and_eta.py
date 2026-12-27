"""Tests for M3: spatial location store, nearest-rider selection, 60s offline detection, ETA."""

from __future__ import annotations

import time

import httpx
import pytest

from tests.conftest import provision_actors


@pytest.mark.asyncio
async def test_nearest_rider_and_offline_detection(client: httpx.AsyncClient, app_instance):
    actors = await provision_actors(client, riders=2, restaurants=1, customers=1)
    r_near, r_far = actors["riders"]

    # Place r_near very close and r_far 3km away
    await client.post(
        f"/api/riders/{r_near['id']}/location",
        headers={"Authorization": f"Bearer {r_near['token']}"},
        json={"lat": 12.9716, "lng": 77.5946, "speed_kmh": 24.0},
    )
    await client.post(
        f"/api/riders/{r_far['id']}/location",
        headers={"Authorization": f"Bearer {r_far['token']}"},
        json={"lat": 13.0000, "lng": 77.5946, "speed_kmh": 24.0},
    )

    store = app_instance.state.location_store
    nearest = store.find_nearby_online(12.9716, 77.5946, radius_km=10.0)
    assert [r.rider_id for r in nearest[:2]] == [r_near["id"], r_far["id"]]

    # Simulate r_near going silent for 65 seconds -> marked OFFLINE
    store.update_location(
        r_near["id"], 12.9716, 77.5946, ts=time.time() - 65.0, record_history=False
    )
    went_offline = store.reap_offline_riders()
    # Even if already marked OFFLINE on stale ping, it must NOT appear in online search!
    assert store.get_rider_state(r_near["id"]).status == "OFFLINE"
    online_now = store.find_nearby_online(12.9716, 77.5946, radius_km=10.0)
    assert all(r.rider_id != r_near["id"] for r in online_now)
    assert any(r.rider_id == r_far["id"] for r in online_now)

    # Fresh ping brings rider right back ONLINE
    ping = await client.post(
        f"/api/riders/{r_near['id']}/location",
        headers={"Authorization": f"Bearer {r_near['token']}"},
        json={"lat": 12.9720, "lng": 77.5946},
    )
    assert ping.status_code == 200
    assert ping.json()["status"] == "ONLINE"
    assert store.get_rider_state(r_near["id"]).status == "ONLINE"
