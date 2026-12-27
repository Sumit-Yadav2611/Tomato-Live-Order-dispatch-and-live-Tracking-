"""AI Support endpoint grounded strictly in real tool calls."""

from __future__ import annotations

from fastapi import APIRouter, Depends, Request

from app.auth import Actor, get_current_actor
from app.errors import AppError
from app.models import SupportAskRequest
from app.state_machine import can_view_order

router = APIRouter(prefix="/api/support", tags=["AI Support"])


@router.post("/ask", summary="Ask where an order is or why it is late (grounded tool calls)")
async def ask_support(
    payload: SupportAskRequest,
    request: Request,
    actor: Actor = Depends(get_current_actor),
) -> dict:
    db = request.app.state.db
    support_ai = request.app.state.support_ai

    if payload.order_id:
        order = db.fetch_one("SELECT * FROM orders WHERE id = ?", (payload.order_id,))
        if order is not None and not can_view_order(actor, order):
            raise AppError(
                403,
                "FORBIDDEN",
                "You are not authorized to query support for this order",
            )

    return await support_ai.ask(payload.order_id, payload.question)
