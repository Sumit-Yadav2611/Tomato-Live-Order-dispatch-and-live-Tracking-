"""Payment webhook signature verification (HMAC-SHA256), replay guard, and idempotency."""

from __future__ import annotations

import hashlib
import hmac
import json
import sqlite3
import time
from typing import Any

from app.config import Settings
from app.db import Database, row_to_dict
from app.errors import AppError
from app.metrics import MetricsRegistry
from app.state_machine import apply_order_transition_in_tx


def sign_webhook_payload(secret: str, raw_body: bytes, timestamp: int | None = None) -> str:
    """Helper to generate a valid ``X-Signature`` header (used in tests & simulator)."""
    ts = int(timestamp if timestamp is not None else time.time())
    signed_payload = f"{ts}.".encode("utf-8") + raw_body
    digest = hmac.new(secret.encode("utf-8"), signed_payload, hashlib.sha256).hexdigest()
    return f"t={ts},v1={digest}"


def verify_webhook_signature(
    settings: Settings,
    raw_body: bytes,
    signature_header: str | None,
    *,
    now: float | None = None,
) -> int:
    """Verify ``X-Signature: t=<unix>,v1=<hex>`` using constant-time HMAC-SHA256."""
    if not signature_header or not signature_header.strip():
        raise AppError(401, "INVALID_WEBHOOK_SIGNATURE", "Missing X-Signature header")

    timestamp_val: int | None = None
    signatures: list[str] = []
    for part in signature_header.split(","):
        item = part.strip()
        if not item or "=" not in item:
            continue
        k, v = item.split("=", 1)
        k = k.strip()
        v = v.strip()
        if k == "t":
            try:
                timestamp_val = int(v)
            except ValueError as exc:
                raise AppError(
                    401, "INVALID_WEBHOOK_SIGNATURE", "Invalid timestamp in X-Signature"
                ) from exc
        elif k == "v1" and v:
            signatures.append(v.lower())

    if timestamp_val is None or not signatures:
        raise AppError(
            401,
            "INVALID_WEBHOOK_SIGNATURE",
            "X-Signature must include valid 't=<unix>' and 'v1=<hex>' components",
        )

    current_ts = now if now is not None else time.time()
    age = current_ts - timestamp_val
    if age > settings.webhook_tolerance_seconds or age < -60:
        raise AppError(
            401,
            "WEBHOOK_TIMESTAMP_OUT_OF_RANGE",
            "Webhook signature timestamp is outside the allowed tolerance window",
            details={
                "tolerance_seconds": settings.webhook_tolerance_seconds,
                "age_seconds": round(age, 1),
            },
        )

    signed_payload = f"{timestamp_val}.".encode("utf-8") + raw_body
    expected = hmac.new(
        settings.webhook_secret.encode("utf-8"),
        signed_payload,
        hashlib.sha256,
    ).hexdigest()

    if not any(hmac.compare_digest(expected, candidate) for candidate in signatures):
        raise AppError(
            401,
            "INVALID_WEBHOOK_SIGNATURE",
            "Webhook HMAC-SHA256 signature verification failed",
        )

    return timestamp_val


def process_payment_event_in_tx(
    db: Database,
    conn: sqlite3.Connection,
    metrics: MetricsRegistry,
    *,
    event_id: str,
    event_type: str,
    order_id: str,
    amount: float | None,
    raw_payload: dict[str, Any],
) -> dict[str, Any]:
    """Process a verified payment webhook idempotently inside an atomic DB transaction."""
    existing = row_to_dict(
        conn.execute(
            "SELECT event_id, order_id, event_type, processed_at FROM processed_webhooks WHERE event_id = ?",
            (event_id,),
        ).fetchone()
    )
    if existing is not None:
        metrics.inc("payments_replayed")
        order_row = row_to_dict(conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone())
        return {
            "status": "already_processed",
            "event_id": event_id,
            "order_id": order_id,
            "order_status": order_row["status"] if order_row else None,
            "order": order_row,
            "auto_accepted": False,
        }

    order = row_to_dict(conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone())
    if order is None:
        raise AppError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")

    if event_type == "payment.succeeded":
        if amount is not None and abs(float(amount) - float(order["total"])) > 0.01:
            raise AppError(
                400,
                "PAYMENT_AMOUNT_MISMATCH",
                "Payment amount does not match order total",
                details={
                    "expected_total": round(float(order["total"]), 2),
                    "received_amount": round(float(amount), 2),
                },
            )

        now = time.time()
        conn.execute(
            """
            INSERT INTO processed_webhooks (event_id, event_type, order_id, payload_json, processed_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (event_id, event_type, order_id, json.dumps(raw_payload), now),
        )
        conn.execute(
            """
            UPDATE orders
            SET payment_status = 'PAID', payment_event_id = ?, updated_at = ?
            WHERE id = ?
            """,
            (event_id, now, order_id),
        )
        db.record_order_event(
            conn,
            order_id=order_id,
            event_type="PAYMENT_SUCCEEDED",
            from_status=order["status"],
            to_status=order["status"],
            actor_id="payment_gateway",
            actor_role="system",
            metadata={"event_id": event_id, "amount": amount},
            ts=now,
        )

        auto_accepted = False
        updated_order = row_to_dict(conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone())
        if order["status"] == "PLACED":
            updated_order, _ = apply_order_transition_in_tx(
                db,
                conn,
                order_id,
                "ACCEPTED",
                actor_id="payment_gateway",
                actor_role="system",
                note=f"Auto-accepted after payment webhook {event_id}",
                bypass_payment_gate=True,
            )
            auto_accepted = True

        metrics.inc("payments_succeeded")
        return {
            "status": "processed",
            "event_id": event_id,
            "order_id": order_id,
            "order_status": updated_order["status"] if updated_order else None,
            "order": updated_order,
            "auto_accepted": auto_accepted,
        }

    if event_type == "payment.failed":
        now = time.time()
        conn.execute(
            """
            INSERT INTO processed_webhooks (event_id, event_type, order_id, payload_json, processed_at)
            VALUES (?, ?, ?, ?, ?)
            """,
            (event_id, event_type, order_id, json.dumps(raw_payload), now),
        )
        conn.execute(
            """
            UPDATE orders
            SET payment_status = 'FAILED', payment_event_id = ?, updated_at = ?
            WHERE id = ?
            """,
            (event_id, now, order_id),
        )
        db.record_order_event(
            conn,
            order_id=order_id,
            event_type="PAYMENT_FAILED",
            from_status=order["status"],
            to_status=order["status"],
            actor_id="payment_gateway",
            actor_role="system",
            metadata={"event_id": event_id, "reason": raw_payload.get("data", {}).get("reason")},
            ts=now,
        )
        updated_order = row_to_dict(conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone())
        return {
            "status": "processed",
            "event_id": event_id,
            "order_id": order_id,
            "order_status": updated_order["status"] if updated_order else None,
            "order": updated_order,
            "auto_accepted": False,
        }

    # Unknown webhook event types are stored idempotently and ignored cleanly.
    now = time.time()
    conn.execute(
        """
        INSERT INTO processed_webhooks (event_id, event_type, order_id, payload_json, processed_at)
        VALUES (?, ?, ?, ?, ?)
        """,
        (event_id, event_type, order_id, json.dumps(raw_payload), now),
    )
    return {
        "status": "ignored",
        "event_id": event_id,
        "order_id": order_id,
        "event_type": event_type,
        "auto_accepted": False,
    }
