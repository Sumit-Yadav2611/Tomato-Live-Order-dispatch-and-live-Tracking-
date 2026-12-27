"""Geospatial math: Haversine distance, bearing, grid cells, and route detour."""

from __future__ import annotations

import math

EARTH_RADIUS_KM = 6371.0088
ROAD_DISTANCE_FACTOR = 1.28


def haversine_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    """Great-circle distance in kilometers between two WGS84 points."""
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dphi = math.radians(lat2 - lat1)
    dlam = math.radians(lng2 - lng1)

    a = (
        math.sin(dphi * 0.5) ** 2
        + math.cos(phi1) * math.cos(phi2) * math.sin(dlam * 0.5) ** 2
    )
    return 2.0 * EARTH_RADIUS_KM * math.asin(min(1.0, math.sqrt(a)))


def road_distance_km(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    return haversine_km(lat1, lng1, lat2, lng2) * ROAD_DISTANCE_FACTOR


def bearing_degrees(lat1: float, lng1: float, lat2: float, lng2: float) -> float:
    phi1 = math.radians(lat1)
    phi2 = math.radians(lat2)
    dlam = math.radians(lng2 - lng1)
    y = math.sin(dlam) * math.cos(phi2)
    x = math.cos(phi1) * math.sin(phi2) - math.sin(phi1) * math.cos(phi2) * math.cos(dlam)
    return (math.degrees(math.atan2(y, x)) + 360.0) % 360.0


def angular_diff_degrees(a: float, b: float) -> float:
    diff = abs(a - b) % 360.0
    return 360.0 - diff if diff > 180.0 else diff


def grid_cell(lat: float, lng: float, cell_km: float = 1.0) -> tuple[int, int]:
    """Map (lat, lng) to an approximate square grid cell of size ``cell_km``."""
    lat_step = cell_km / 111.32
    cos_lat = max(0.1, abs(math.cos(math.radians(lat))))
    lng_step = cell_km / (111.32 * cos_lat)
    return (math.floor(lat / lat_step), math.floor(lng / lng_step))


def cell_radius_bounds(lat: float, radius_km: float, cell_km: float = 1.0) -> tuple[int, int]:
    """Number of grid cells to expand in lat and lng directions for a radius."""
    dlat = max(1, math.ceil(radius_km / cell_km))
    cos_lat = max(0.1, abs(math.cos(math.radians(lat))))
    # Slightly over-search longitude ring to handle latitude variation cleanly.
    dlng = max(1, math.ceil(radius_km / max(0.1, cell_km * cos_lat)) + 1)
    return (dlat, dlng)


def cell_key(cell: tuple[int, int]) -> str:
    return f"{cell[0]}:{cell[1]}"


def batch_detour_km(
    rider_lat: float,
    rider_lng: float,
    pickup1_lat: float,
    pickup1_lng: float,
    drop1_lat: float,
    drop1_lng: float,
    pickup2_lat: float,
    pickup2_lng: float,
    drop2_lat: float,
    drop2_lng: float,
) -> float:
    """Compute added distance of serving Order 2 alongside active Order 1.

    Evaluates best feasible stop ordering (P2->D1->D2 or P2->D2->D1) compared to
    completing Order 1 alone and then starting Order 2 separately.
    """
    solo_cost = (
        haversine_km(rider_lat, rider_lng, drop1_lat, drop1_lng)
        + haversine_km(drop1_lat, drop1_lng, pickup2_lat, pickup2_lng)
        + haversine_km(pickup2_lat, pickup2_lng, drop2_lat, drop2_lng)
    )
    combo_a = (
        haversine_km(rider_lat, rider_lng, pickup2_lat, pickup2_lng)
        + haversine_km(pickup2_lat, pickup2_lng, drop1_lat, drop1_lng)
        + haversine_km(drop1_lat, drop1_lng, drop2_lat, drop2_lng)
    )
    combo_b = (
        haversine_km(rider_lat, rider_lng, pickup2_lat, pickup2_lng)
        + haversine_km(pickup2_lat, pickup2_lng, drop2_lat, drop2_lng)
        + haversine_km(drop2_lat, drop2_lng, drop1_lat, drop1_lng)
    )
    # Also compute extra distance imposed specifically on Order 1 relative to direct drop.
    direct_o1 = haversine_km(rider_lat, rider_lng, drop1_lat, drop1_lng)
    detour_o1_a = (
        haversine_km(rider_lat, rider_lng, pickup2_lat, pickup2_lng)
        + haversine_km(pickup2_lat, pickup2_lng, drop1_lat, drop1_lng)
        - direct_o1
    )
    best_combo = min(combo_a, combo_b)
    if best_combo < solo_cost:
        return max(0.0, detour_o1_a)
    return max(0.0, best_combo - direct_o1)
