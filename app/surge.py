"""Live zone surge tracker based on active demand vs online rider supply."""

from __future__ import annotations

from typing import Any

from app.db import Database
from app.geo import grid_cell
from app.location_store import SpatialGridLocationStore

SURGE_CELL_KM = 2.0


def _tier_multiplier(ratio: float) -> float:
    if ratio < 1.2:
        return 1.0
    if ratio < 2.0:
        return 1.15
    if ratio < 3.0:
        return 1.35
    if ratio < 4.5:
        return 1.6
    return 2.0


class SurgeTracker:
    def __init__(self, db: Database, location_store: SpatialGridLocationStore) -> None:
        self.db = db
        self.location_store = location_store

    def get_zone_surge(self, lat: float, lng: float) -> dict[str, Any]:
        target_cell = grid_cell(lat, lng, SURGE_CELL_KM)
        active_orders = self.db.fetch_all(
            """
            SELECT pickup_lat, pickup_lng, status
            FROM orders
            WHERE status IN ('PLACED', 'ACCEPTED', 'READY', 'PICKED_UP')
            """
        )
        demand_count = 0
        waiting_dispatch = 0
        for order in active_orders:
            cell = grid_cell(float(order["pickup_lat"]), float(order["pickup_lng"]), SURGE_CELL_KM)
            if cell == target_cell:
                demand_count += 1
                if order["status"] == "READY":
                    waiting_dispatch += 1

        online_riders = self.location_store.count_online_near(lat, lng, radius_km=SURGE_CELL_KM * 1.25)
        ratio = demand_count / max(online_riders, 1)
        multiplier = _tier_multiplier(ratio)
        return {
            "zone": f"{target_cell[0]}:{target_cell[1]}",
            "lat": round(lat, 5),
            "lng": round(lng, 5),
            "active_orders": demand_count,
            "ready_waiting": waiting_dispatch,
            "online_riders": online_riders,
            "demand_supply_ratio": round(ratio, 2),
            "multiplier": multiplier,
            "traffic_factor": round(1.0 + (multiplier - 1.0) * 0.45, 2),
        }

    def get_heatmap(self) -> list[dict[str, Any]]:
        active_orders = self.db.fetch_all(
            """
            SELECT pickup_lat, pickup_lng, status
            FROM orders
            WHERE status IN ('PLACED', 'ACCEPTED', 'READY', 'PICKED_UP')
            """
        )
        buckets: dict[tuple[int, int], dict[str, Any]] = {}
        for order in active_orders:
            lat = float(order["pickup_lat"])
            lng = float(order["pickup_lng"])
            cell = grid_cell(lat, lng, SURGE_CELL_KM)
            entry = buckets.get(cell)
            if entry is None:
                entry = {
                    "cell": f"{cell[0]}:{cell[1]}",
                    "lat_sum": 0.0,
                    "lng_sum": 0.0,
                    "active_orders": 0,
                    "ready_waiting": 0,
                }
                buckets[cell] = entry
            entry["lat_sum"] += lat
            entry["lng_sum"] += lng
            entry["active_orders"] += 1
            if order["status"] == "READY":
                entry["ready_waiting"] += 1

        zones: list[dict[str, Any]] = []
        for cell, info in buckets.items():
            count = info["active_orders"]
            clat = info["lat_sum"] / count
            clng = info["lng_sum"] / count
            online = self.location_store.count_online_near(clat, clng, radius_km=SURGE_CELL_KM * 1.25)
            ratio = count / max(online, 1)
            mult = _tier_multiplier(ratio)
            zones.append(
                {
                    "zone": info["cell"],
                    "lat": round(clat, 5),
                    "lng": round(clng, 5),
                    "active_orders": count,
                    "ready_waiting": info["ready_waiting"],
                    "online_riders": online,
                    "demand_supply_ratio": round(ratio, 2),
                    "multiplier": mult,
                }
            )
        zones.sort(key=lambda z: (-z["multiplier"], -z["active_orders"]))
        return zones
