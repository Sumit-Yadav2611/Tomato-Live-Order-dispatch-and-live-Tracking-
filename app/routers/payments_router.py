"""Payment webhook endpoint with HMAC-SHA256 verification and idempotency."""

from __future__ import annotations

import json

from fastapi import APIRouter, Header, Request

from app.errors import AppError
from app.eta import compute_eta
from app.models import PaymentWebhookPayload
from app.payments import process_payment_event_in_tx, verify_webhook_signature

router = APIRouter(prefix="/api/payments", tags=["Payments"])


@router.post("/webhook", summary="Process signed payment provider webhook idempotently")
async def payment_webhook(
    request: Request,
    x_signature: str | None = Header(default=None, alias="X-Signature"),
) -> dict:
    settings = request.app.state.settings
    db = request.app.state.db
    metrics = request.app.state.metrics
    hub = request.app.state.realtime_hub
    location_store = request.app.state.location_store
    surge_tracker = request.app.state.surge_tracker

    raw_body = await request.body()
    try:
        verify_webhook_signature(settings, raw_body, x_signature)
    except AppError:
        metrics.inc("payments_rejected")
        raise

    try:
        data_dict = json.loads(raw_body.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise AppError(400, "INVALID_JSON", "Webhook body must be valid JSON") from exc

    try:
        payload = PaymentWebhookPayload.model_validate(data_dict)
    except Exception as exc:
        raise AppError(422, "VALIDATION_ERROR", f"Invalid webhook payload: {exc}") from exc

    async with db.async_write_tx() as conn:
        result = process_payment_event_in_tx(
            db,
            conn,
            metrics,
            event_id=payload.id,
            event_type=payload.type,
            order_id=payload.data.order_id,
            amount=payload.data.amount,
            raw_payload=data_dict,
        )

    order_row = result.pop("order", None)
    if result.get("auto_accepted") and order_row is not None:
        eta_info = compute_eta(order_row, location_store, surge_tracker)
        await hub.publish_order(
            order_row["id"],
            "status_changed",
            {
                "order_id": order_row["id"],
                "from_status": "PLACED",
                "status": "ACCEPTED",
                "payment_status": "PAID",
                "eta_seconds": eta_info["eta_seconds"],
                "eta_minutes": eta_info["eta_minutes"],
                "phase": eta_info["phase"],
            },
        )
    elif payload.type == "payment.failed" and order_row is not None:
        await hub.publish_order(
            order_row["id"],
            "payment_failed",
            {"order_id": order_row["id"], "event_id": payload.id},
        )
    return result
