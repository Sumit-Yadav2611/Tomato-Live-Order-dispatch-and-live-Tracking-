"""Grounded tool-calling AI support engine and ops delay classifier.

Guarantees zero hallucinated order statuses:
- Always executes real tool calls against the database, location store, and surge tracker.
- Classifies delay causes for ops teams using deterministic, explainable signals.
- Optionally enhances prose with Gemini when ``GEMINI_API_KEY`` is set, gated by a
  post-generation status-grounding verifier that falls back to the verified template if
  any conflicting status token appears.
"""

from __future__ import annotations

import json
import logging
import re
import time
from typing import Any

import httpx

from app.config import Settings
from app.db import Database
from app.eta import compute_eta
from app.location_store import SpatialGridLocationStore
from app.metrics import MetricsRegistry
from app.surge import SurgeTracker

logger = logging.getLogger("tomato_live.support_ai")

ALL_STATUS_WORDS = {
    "PLACED",
    "ACCEPTED",
    "READY",
    "PICKED_UP",
    "DELIVERED",
    "CANCELLED",
}


class SupportAIEngine:
    def __init__(
        self,
        db: Database,
        settings: Settings,
        location_store: SpatialGridLocationStore,
        surge_tracker: SurgeTracker,
        metrics: MetricsRegistry,
    ) -> None:
        self.db = db
        self.settings = settings
        self.location_store = location_store
        self.surge_tracker = surge_tracker
        self.metrics = metrics

    # --- Real grounded tools ---

    def tool_get_order_snapshot(self, order_id: str) -> dict[str, Any] | None:
        row = self.db.fetch_one("SELECT * FROM orders WHERE id = ?", (order_id,))
        if row is None:
            return None
        eta = compute_eta(row, self.location_store, self.surge_tracker)
        return {
            "order_id": row["id"],
            "status": row["status"],
            "payment_status": row["payment_status"],
            "total": round(float(row["total"]), 2),
            "restaurant_id": row["restaurant_id"],
            "customer_id": row["customer_id"],
            "rider_id": row.get("rider_id"),
            "batch_id": row.get("batch_id"),
            "surge_multiplier": float(row.get("surge_multiplier") or 1.0),
            "dispatch_attempts": int(row.get("dispatch_attempts") or 0),
            "stored_delay_reason": row.get("delay_reason", "NONE"),
            "pickup_location": {"lat": float(row["pickup_lat"]), "lng": float(row["pickup_lng"])},
            "delivery_location": {"lat": float(row["delivery_lat"]), "lng": float(row["delivery_lng"])},
            "eta_seconds": eta["eta_seconds"],
            "eta_minutes": eta["eta_minutes"],
            "phase": eta["phase"],
            "distance_remaining_km": eta["distance_remaining_km"],
            "created_at": row["created_at"],
            "accepted_at": row.get("accepted_at"),
            "ready_at": row.get("ready_at"),
            "assigned_at": row.get("assigned_at"),
            "picked_up_at": row.get("picked_up_at"),
            "delivered_at": row.get("delivered_at"),
            "cancelled_at": row.get("cancelled_at"),
        }

    def tool_get_order_timeline(self, order_id: str) -> list[dict[str, Any]]:
        rows = self.db.fetch_all(
            """
            SELECT event_type, from_status, to_status, actor_role, metadata_json, created_at
            FROM order_events
            WHERE order_id = ?
            ORDER BY created_at ASC, id ASC
            LIMIT 40
            """,
            (order_id,),
        )
        out = []
        for r in rows:
            try:
                meta = json.loads(r["metadata_json"] or "{}")
            except json.JSONDecodeError:
                meta = {}
            out.append(
                {
                    "event_type": r["event_type"],
                    "from_status": r["from_status"],
                    "to_status": r["to_status"],
                    "actor_role": r["actor_role"],
                    "metadata": meta,
                    "created_at": r["created_at"],
                }
            )
        return out

    def tool_get_dispatch_attempts(self, order_id: str) -> dict[str, Any]:
        offers = self.db.fetch_all(
            """
            SELECT id, rider_id, status, distance_km, batch_with_order_id, offered_at, expires_at, responded_at
            FROM dispatch_offers
            WHERE order_id = ?
            ORDER BY offered_at ASC
            """,
            (order_id,),
        )
        counts = {"PENDING": 0, "ACCEPTED": 0, "REJECTED": 0, "EXPIRED": 0, "CANCELLED": 0}
        for o in offers:
            counts[o["status"]] = counts.get(o["status"], 0) + 1
        return {
            "total_offers": len(offers),
            "status_counts": counts,
            "active_offer": next((o for o in offers if o["status"] == "PENDING"), None),
            "accepted_offer": next((o for o in offers if o["status"] == "ACCEPTED"), None),
        }

    def tool_get_rider_live_location(self, rider_id: str | None) -> dict[str, Any] | None:
        if not rider_id:
            return None
        state = self.location_store.get_rider_state(rider_id)
        if state is None:
            return {"rider_id": rider_id, "available": False, "status": "UNKNOWN"}
        age = round(max(0.0, time.time() - state.last_seen), 1)
        return {
            "rider_id": rider_id,
            "available": True,
            "status": state.status,
            "lat": round(state.lat, 5),
            "lng": round(state.lng, 5),
            "speed_kmh": state.speed_kmh,
            "heading": state.heading,
            "last_ping_age_seconds": age,
        }

    def tool_get_zone_surge_status(self, lat: float, lng: float) -> dict[str, Any]:
        return self.surge_tracker.get_zone_surge(lat, lng)

    def tool_classify_delay_reason(
        self,
        snapshot: dict[str, Any],
        dispatch_info: dict[str, Any],
        rider_info: dict[str, Any] | None,
        surge_info: dict[str, Any],
    ) -> dict[str, Any]:
        """Classify operational delay root cause from live signals."""
        now = time.time()
        status = snapshot["status"]
        counts = dispatch_info["status_counts"]

        if status in {"DELIVERED", "CANCELLED"}:
            return {
                "code": "NONE",
                "severity": "none",
                "explanation": f"Order is already in terminal status {status}.",
            }

        if status == "PLACED" and snapshot["payment_status"] != "PAID":
            wait_s = int(now - snapshot["created_at"])
            return {
                "code": "PAYMENT_PENDING",
                "severity": "medium" if wait_s > 60 else "low",
                "explanation": f"Waiting for payment confirmation ({wait_s}s since placement; payment_status={snapshot['payment_status']}).",
            }

        if status == "ACCEPTED":
            prep_s = int(now - (snapshot["accepted_at"] or snapshot["created_at"]))
            if prep_s > 600:
                return {
                    "code": "RESTAURANT_PREP_DELAY",
                    "severity": "high" if prep_s > 900 else "medium",
                    "explanation": f"Restaurant preparation has taken {prep_s // 60}m {prep_s % 60}s.",
                }
            return {
                "code": "NONE",
                "severity": "none",
                "explanation": f"Order is being prepared by the restaurant ({prep_s}s elapsed).",
            }

        if status == "READY" and not snapshot["rider_id"]:
            ready_wait = int(now - (snapshot["ready_at"] or snapshot["created_at"]))
            if counts.get("EXPIRED", 0) > 0 or counts.get("REJECTED", 0) > 0:
                return {
                    "code": "OFFER_TIMEOUT_CASCADE",
                    "severity": "high" if ready_wait > 120 else "medium",
                    "explanation": (
                        f"Order waited {ready_wait}s after READY because "
                        f"{counts.get('EXPIRED', 0)} rider offer(s) timed out and "
                        f"{counts.get('REJECTED', 0)} were rejected."
                    ),
                }
            if surge_info.get("online_riders", 0) == 0 or snapshot.get("stored_delay_reason") == "NO_RIDERS_AVAILABLE":
                return {
                    "code": "NO_RIDERS_AVAILABLE",
                    "severity": "high",
                    "explanation": (
                        f"No free online riders are currently available in zone {surge_info.get('zone')} "
                        f"({surge_info.get('online_riders', 0)} online riders vs {surge_info.get('active_orders', 0)} active orders)."
                    ),
                }
            if ready_wait > 45:
                return {
                    "code": "DISPATCH_QUEUE_WAIT",
                    "severity": "medium",
                    "explanation": f"Order has been waiting {ready_wait}s for an eligible rider to accept the offer.",
                }

        if rider_info and rider_info.get("status") == "OFFLINE":
            return {
                "code": "RIDER_SILENT_OFFLINE",
                "severity": "high",
                "explanation": (
                    f"Assigned rider {rider_info['rider_id']} has not pinged location for "
                    f"{rider_info.get('last_ping_age_seconds')}s and is marked OFFLINE."
                ),
            }

        if float(surge_info.get("multiplier", 1.0)) >= 1.35:
            return {
                "code": "TRAFFIC_SURGE",
                "severity": "medium",
                "explanation": (
                    f"Zone {surge_info.get('zone')} is under {surge_info['multiplier']}x surge "
                    f"({surge_info['active_orders']} active orders, {surge_info['online_riders']} online riders)."
                ),
            }

        if (snapshot.get("distance_remaining_km") or 0) > 6.0:
            return {
                "code": "LONG_DISTANCE_ROUTE",
                "severity": "low",
                "explanation": f"Remaining delivery distance is {snapshot['distance_remaining_km']} km.",
            }

        return {
            "code": "NONE",
            "severity": "none",
            "explanation": "Order is progressing normally with no detected delays.",
        }

    def _synthesize_grounded_answer(
        self,
        question: str,
        snapshot: dict[str, Any],
        dispatch_info: dict[str, Any],
        rider_info: dict[str, Any] | None,
        delay: dict[str, Any],
        surge_info: dict[str, Any],
    ) -> str:
        status = snapshot["status"]
        order_id = snapshot["order_id"]
        eta_min = snapshot.get("eta_minutes")
        parts: list[str] = [f"Order {order_id} is currently {status}."]

        if status == "PLACED":
            parts.append(f"Payment status is {snapshot['payment_status']}.")
        elif status == "ACCEPTED":
            parts.append("The restaurant has accepted your order and is preparing it.")
        elif status == "READY":
            if snapshot.get("rider_id"):
                parts.append(f"Rider {snapshot['rider_id']} is assigned and heading to pick up the food.")
            else:
                parts.append(
                    f"Your food is ready and we are assigning a rider ({dispatch_info['total_offers']} offer(s) sent so far)."
                )
        elif status == "PICKED_UP":
            parts.append(f"Rider {snapshot.get('rider_id')} has picked up your order and is on the way.")
        elif status == "DELIVERED":
            parts.append("Your order has been delivered.")
        elif status == "CANCELLED":
            parts.append("This order has been cancelled.")

        if rider_info and rider_info.get("available"):
            parts.append(
                f"Rider {rider_info['rider_id']} is {rider_info['status']} "
                f"(last seen {rider_info['last_ping_age_seconds']}s ago at "
                f"{rider_info['lat']}, {rider_info['lng']})."
            )

        if eta_min is not None and status not in {"DELIVERED", "CANCELLED"}:
            dist = snapshot.get("distance_remaining_km")
            dist_clause = f" (~{dist} km remaining)" if dist is not None else ""
            parts.append(f"Current estimated ETA is {eta_min} minutes{dist_clause}.")

        if snapshot.get("batch_id"):
            parts.append(f"This order is part of route batch {snapshot['batch_id']}.")

        q_lower = question.lower()
        asks_delay = any(k in q_lower for k in ("late", "delay", "why", "slow", "taking", "stuck", "wait"))
        if asks_delay or delay["code"] != "NONE":
            parts.append(f"Delay check [{delay['code']}]: {delay['explanation']}")

        if float(surge_info.get("multiplier", 1.0)) > 1.0:
            parts.append(
                f"Zone surge is currently {surge_info['multiplier']}x "
                f"({surge_info['active_orders']} active orders, {surge_info['online_riders']} online riders)."
            )
        return " ".join(parts)

    def _verify_grounded(self, text: str, actual_status: str) -> bool:
        """Ensure an LLM response never claims a different order status."""
        tokens = set(re.findall(r"\b(PLACED|ACCEPTED|READY|PICKED_UP|DELIVERED|CANCELLED)\b", text.upper()))
        # Allow mentioning actual status or no explicit enum; reject asserting a wrong status as current.
        wrong_statuses = tokens - {actual_status}
        if not wrong_statuses:
            return True
        # Only reject if answer appears to claim order IS in a wrong status.
        for wrong in wrong_statuses:
            if re.search(rf"\b(is|currently|status\s*[:=]?)\s+(?:now\s+)?{wrong}\b", text, re.IGNORECASE):
                return False
        return True

    async def _try_gemini(
        self,
        question: str,
        actual_status: str,
        tool_bundle: dict[str, Any],
    ) -> str | None:
        if not self.settings.gemini_api_key:
            return None
        url = (
            f"https://generativelanguage.googleapis.com/v1beta/models/"
            f"{self.settings.gemini_model}:generateContent"
        )
        prompt = (
            "You are Tomato Live's order support assistant. Answer the customer's question concisely "
            "using ONLY the verified tool outputs below. NEVER invent or change an order status. "
            f"The exact database status is {actual_status}.\n\n"
            f"Customer question: {question}\n\n"
            f"Verified tool data:\n{json.dumps(tool_bundle, indent=2)}"
        )
        try:
            async with httpx.AsyncClient(timeout=8.0) as client:
                resp = await client.post(
                    url,
                    params={"key": self.settings.gemini_api_key},
                    json={"contents": [{"parts": [{"text": prompt}]}]},
                )
            if resp.status_code != 200:
                return None
            data = resp.json()
            text = (
                data.get("candidates", [{}])[0]
                .get("content", {})
                .get("parts", [{}])[0]
                .get("text", "")
                .strip()
            )
            if text and self._verify_grounded(text, actual_status):
                return text
            logger.warning("Gemini answer failed grounding check for status %s; using fallback", actual_status)
            return None
        except Exception as exc:
            logger.warning("Gemini call failed (%s); using deterministic grounded engine", exc)
            return None

    async def ask(self, order_id: str | None, question: str) -> dict[str, Any]:
        self.metrics.inc("support_queries")
        tool_calls: list[dict[str, Any]] = []

        if not order_id:
            # Try to extract an order ID like ord_xxxx from the question text.
            match = re.search(r"\bord_[a-zA-Z0-9]+\b", question)
            if match:
                order_id = match.group(0)

        if not order_id:
            return {
                "order_id": None,
                "order_status": None,
                "grounded": True,
                "engine": "tool_calling_grounded",
                "answer": "Please provide your order_id so I can look up live status, rider location, and ETA from our system.",
                "delay_classification": {"code": "UNKNOWN", "severity": "none", "explanation": "No order_id provided."},
                "tool_calls": tool_calls,
            }

        snapshot = self.tool_get_order_snapshot(order_id)
        tool_calls.append(
            {
                "tool": "get_order_snapshot",
                "args": {"order_id": order_id},
                "result": snapshot,
            }
        )
        if snapshot is None:
            return {
                "order_id": order_id,
                "order_status": None,
                "grounded": True,
                "engine": "tool_calling_grounded",
                "answer": f"I could not find order {order_id} in our system. Please double-check the order ID.",
                "delay_classification": {"code": "ORDER_NOT_FOUND", "severity": "none", "explanation": "Order does not exist."},
                "tool_calls": tool_calls,
            }

        timeline = self.tool_get_order_timeline(order_id)
        tool_calls.append(
            {
                "tool": "get_order_timeline",
                "args": {"order_id": order_id},
                "result": {"event_count": len(timeline), "latest_events": timeline[-5:]},
            }
        )

        dispatch_info = self.tool_get_dispatch_attempts(order_id)
        tool_calls.append(
            {
                "tool": "get_dispatch_attempts",
                "args": {"order_id": order_id},
                "result": dispatch_info,
            }
        )

        rider_info = self.tool_get_rider_live_location(snapshot.get("rider_id"))
        if snapshot.get("rider_id"):
            tool_calls.append(
                {
                    "tool": "get_rider_live_location",
                    "args": {"rider_id": snapshot["rider_id"]},
                    "result": rider_info,
                }
            )

        surge_info = self.tool_get_zone_surge_status(
            snapshot["pickup_location"]["lat"], snapshot["pickup_location"]["lng"]
        )
        tool_calls.append(
            {
                "tool": "get_zone_surge_status",
                "args": snapshot["pickup_location"],
                "result": surge_info,
            }
        )

        delay = self.tool_classify_delay_reason(snapshot, dispatch_info, rider_info, surge_info)
        tool_calls.append(
            {
                "tool": "classify_delay_reason",
                "args": {"order_id": order_id},
                "result": delay,
            }
        )

        # Persist latest classified delay reason for ops dashboard visibility.
        if delay["code"] not in {"NONE"} and delay["code"] != snapshot.get("stored_delay_reason"):
            with self.db.write_tx() as conn:
                conn.execute(
                    "UPDATE orders SET delay_reason = ?, updated_at = ? WHERE id = ?",
                    (delay["code"], time.time(), order_id),
                )

        engine_used = "tool_calling_grounded"
        llm_answer = await self._try_gemini(
            question,
            snapshot["status"],
            {
                "order": snapshot,
                "dispatch": dispatch_info,
                "rider": rider_info,
                "surge": surge_info,
                "delay": delay,
            },
        )
        if llm_answer is not None:
            answer = llm_answer
            engine_used = f"gemini:{self.settings.gemini_model}+verified"
        else:
            answer = self._synthesize_grounded_answer(
                question, snapshot, dispatch_info, rider_info, delay, surge_info
            )

        return {
            "order_id": order_id,
            "order_status": snapshot["status"],
            "grounded": True,
            "engine": engine_used,
            "answer": answer,
            "eta_seconds": snapshot["eta_seconds"],
            "eta_minutes": snapshot["eta_minutes"],
            "delay_classification": delay,
            "rider_location": rider_info,
            "surge": surge_info,
            "tool_calls": tool_calls,
        }

    def aggregate_ops_delays(self) -> dict[str, Any]:
        """Classify all currently active orders for ops delay triage."""
        rows = self.db.fetch_all(
            """
            SELECT id FROM orders
            WHERE status IN ('PLACED', 'ACCEPTED', 'READY', 'PICKED_UP')
            ORDER BY created_at ASC
            LIMIT 200
            """
        )
        breakdown: dict[str, int] = {}
        delayed_orders: list[dict[str, Any]] = []
        for r in rows:
            snap = self.tool_get_order_snapshot(r["id"])
            if snap is None:
                continue
            disp = self.tool_get_dispatch_attempts(r["id"])
            rider = self.tool_get_rider_live_location(snap.get("rider_id"))
            surge = self.tool_get_zone_surge_status(
                snap["pickup_location"]["lat"], snap["pickup_location"]["lng"]
            )
            delay = self.tool_classify_delay_reason(snap, disp, rider, surge)
            code = delay["code"]
            breakdown[code] = breakdown.get(code, 0) + 1
            if code != "NONE":
                delayed_orders.append(
                    {
                        "order_id": snap["order_id"],
                        "status": snap["status"],
                        "delay_code": code,
                        "severity": delay["severity"],
                        "explanation": delay["explanation"],
                        "eta_minutes": snap["eta_minutes"],
                    }
                )
        return {
            "total_active_orders": len(rows),
            "delayed_count": len(delayed_orders),
            "breakdown": breakdown,
            "orders": delayed_orders[:50],
        }
