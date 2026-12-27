"""Order state machine, RBAC guards, serialization, and atomic transitions."""

from __future__ import annotations

import json
import sqlite3
import time
from typing import Any

from app.auth import Actor
from app.db import Database, row_to_dict
from app.errors import AppError

LEGAL_TRANSITIONS: dict[str, set[str]] = {
    "PLACED": {"ACCEPTED", "CANCELLED"},
    "ACCEPTED": {"READY", "CANCELLED"},
    "READY": {"PICKED_UP", "CANCELLED"},
    "PICKED_UP": {"DELIVERED"},
    "DELIVERED": set(),
    "CANCELLED": set(),
}

STATUS_TIMESTAMP_COLUMN: dict[str, str] = {
    "ACCEPTED": "accepted_at",
    "READY": "ready_at",
    "PICKED_UP": "picked_up_at",
    "DELIVERED": "delivered_at",
    "CANCELLED": "cancelled_at",
}

TERMINAL_STATUSES = {"DELIVERED", "CANCELLED"}


def serialize_order(
    row: dict[str, Any],
    *,
    events: list[dict[str, Any]] | None = None,
    eta_info: dict[str, Any] | None = None,
    rider_location: dict[str, Any] | None = None,
) -> dict[str, Any]:
    items = []
    raw_items = row.get("items_json")
    if raw_items:
        try:
            items = json.loads(raw_items)
        except json.JSONDecodeError:
            items = []

    out: dict[str, Any] = {
        "id": row["id"],
        "status": row["status"],
        "total": round(float(row["total"]), 2),
        "base_total": round(float(row["base_total"]), 2),
        "surge_multiplier": float(row.get("surge_multiplier") or 1.0),
        "surge_fee": round(float(row.get("surge_fee") or 0.0), 2),
        "payment_status": row["payment_status"],
        "payment_event_id": row.get("payment_event_id"),
        "customer_id": row["customer_id"],
        "restaurant_id": row["restaurant_id"],
        "rider_id": row.get("rider_id"),
        "items": items,
        "pickup_location": {
            "lat": float(row["pickup_lat"]),
            "lng": float(row["pickup_lng"]),
        },
        "delivery_location": {
            "lat": float(row["delivery_lat"]),
            "lng": float(row["delivery_lng"]),
        },
        "delivery_address": row.get("delivery_address", ""),
        "eta_seconds": eta_info["eta_seconds"] if eta_info else row.get("eta_seconds"),
        "eta_minutes": eta_info["eta_minutes"] if eta_info else (
            round(row["eta_seconds"] / 60.0, 1) if row.get("eta_seconds") is not None else None
        ),
        "phase": eta_info["phase"] if eta_info else None,
        "batch_id": row.get("batch_id"),
        "is_batched": bool(row.get("batch_id")),
        "delay_reason": row.get("delay_reason", "NONE"),
        "dispatch_attempts": int(row.get("dispatch_attempts") or 0),
        "notes": row.get("notes", ""),
        "version": int(row.get("version") or 1),
        "timestamps": {
            "created_at": row["created_at"],
            "updated_at": row["updated_at"],
            "accepted_at": row.get("accepted_at"),
            "ready_at": row.get("ready_at"),
            "assigned_at": row.get("assigned_at"),
            "picked_up_at": row.get("picked_up_at"),
            "delivered_at": row.get("delivered_at"),
            "cancelled_at": row.get("cancelled_at"),
        },
    }
    if rider_location is not None:
        out["rider_location"] = rider_location
    if events is not None:
        out["timeline"] = events
    return out


def can_view_order(actor: Actor, order: dict[str, Any]) -> bool:
    if actor.role == "admin":
        return True
    if actor.role == "customer" and order["customer_id"] == actor.id:
        return True
    if actor.role == "restaurant" and order["restaurant_id"] == actor.id:
        return True
    if actor.role == "rider" and order.get("rider_id") == actor.id:
        return True
    return False


def assert_can_transition(actor: Actor, order: dict[str, Any], target_status: str) -> None:
    if actor.role == "admin":
        return

    if target_status == "ACCEPTED":
        if actor.role != "restaurant" or order["restaurant_id"] != actor.id:
            raise AppError(
                403,
                "FORBIDDEN",
                "Only the owning restaurant or admin can accept an order",
            )
    elif target_status == "READY":
        if actor.role != "restaurant" or order["restaurant_id"] != actor.id:
            raise AppError(
                403,
                "FORBIDDEN",
                "Only the owning restaurant or admin can mark an order READY",
            )
    elif target_status in {"PICKED_UP", "DELIVERED"}:
        if actor.role != "rider" or order.get("rider_id") != actor.id:
            raise AppError(
                403,
                "FORBIDDEN",
                f"Only the assigned rider or admin can mark an order {target_status}",
            )
    elif target_status == "CANCELLED":
        is_owner = (
            (actor.role == "customer" and order["customer_id"] == actor.id)
            or (actor.role == "restaurant" and order["restaurant_id"] == actor.id)
        )
        if not is_owner:
            raise AppError(
                403,
                "FORBIDDEN",
                "Only the owning customer, restaurant, or admin can cancel an order",
            )


def apply_order_transition_in_tx(
    db: Database,
    conn: sqlite3.Connection,
    order_id: str,
    target_status: str,
    *,
    actor_id: str,
    actor_role: str,
    reason: str | None = None,
    note: str | None = None,
    bypass_payment_gate: bool = False,
) -> tuple[dict[str, Any], str]:
    """Perform an atomic compare-and-swap order state transition inside an open tx."""
    cur = conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,))
    order = row_to_dict(cur.fetchone())
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")

    current_status = order["status"]
    allowed = LEGAL_TRANSITIONS.get(current_status, set())
    if target_status not in allowed:
        raise AppError(
            409,
            "INVALID_STATE_TRANSITION",
            f"Cannot transition order from '{current_status}' to '{target_status}'",
            details={
                "order_id": order_id,
                "from": current_status,
                "to": target_status,
                "allowed_transitions": sorted(allowed),
            },
        )

    # M6 requirement: an order may only be ACCEPTED after payment succeeds.
    if (
        target_status == "ACCEPTED"
        and not bypass_payment_gate
        and order["payment_status"] != "PAID"
    ):
        raise AppError(
            409,
            "PAYMENT_REQUIRED",
            "Order cannot be accepted before payment succeeds",
            details={"order_id": order_id, "payment_status": order["payment_status"]},
        )

    # Cannot pick up an order without an assigned rider.
    if target_status == "PICKED_UP" and not order.get("rider_id"):
        raise AppError(
            409,
            "RIDER_NOT_ASSIGNED",
            "Cannot mark order PICKED_UP before a rider is assigned",
            details={"order_id": order_id},
        )

    now = time.time()
    ts_col = STATUS_TIMESTAMP_COLUMN.get(target_status)
    extra_set = f", {ts_col} = ?" if ts_col else ""
    params: list[Any] = [target_status, now]
    if ts_col:
        params.append(now)
    params.extend([order_id, current_status])

    res = conn.execute(
        f"""
        UPDATE orders
        SET status = ?, updated_at = ?, version = version + 1{extra_set}
        WHERE id = ? AND status = ?
        """,
        tuple(params),
    )
    if res.rowcount != 1:
        raise AppError(
            409,
            "CONCURRENT_STATE_CHANGE",
            "Order state was modified concurrently; please retry",
            details={"order_id": order_id},
        )

    # Release rider capacity & expire pending offers on terminal transitions.
    if target_status == "DELIVERED" and order.get("rider_id"):
        conn.execute(
            """
            UPDATE riders
            SET active_load = CASE WHEN active_load > 0 THEN active_load - 1 ELSE 0 END
            WHERE id = ?
            """,
            (order["rider_id"],),
        )
        conn.execute(
            "UPDATE orders SET eta_seconds = 0 WHERE id = ?",
            (order_id,),
        )
    elif target_status == "CANCELLED":
        conn.execute(
            """
            UPDATE dispatch_offers
            SET status = 'CANCELLED', responded_at = ?
            WHERE order_id = ? AND status = 'PENDING'
            """,
            (now, order_id),
        )
        if order.get("rider_id"):
            conn.execute(
                """
                UPDATE riders
                SET active_load = CASE WHEN active_load > 0 THEN active_load - 1 ELSE 0 END
                WHERE id = ?
                """,
                (order["rider_id"],),
            )

    metadata: dict[str, Any] = {}
    if reason:
        metadata["reason"] = reason
    if note:
        metadata["note"] = note
    db.record_order_event(
        conn,
        order_id=order_id,
        event_type=f"ORDER_{target_status}",
        from_status=current_status,
        to_status=target_status,
        actor_id=actor_id,
        actor_role=actor_role,
        metadata=metadata,
        ts=now,
    )

    updated_cur = conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,))
    updated_order = row_to_dict(updated_cur.fetchone())
    assert updated_order is not None
    return updated_order, current_status
