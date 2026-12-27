"""Async queue-driven dispatch engine with race-proof atomic claim, batching & surge scoring.

Core invariants guaranteed under arbitrary concurrency:
1. Dispatch NEVER runs inside the HTTP request handler; READY orders enqueue a DispatchJob.
2. Multiple async workers drain the queue in parallel.
3. Accepting an offer runs a single BEGIN IMMEDIATE transaction with:
   - conditional order UPDATE (WHERE status='READY' AND rider_id IS NULL)
   - conditional rider capacity UPDATE (WHERE active_load < capacity)
   - conditional offer UPDATE (WHERE status='PENDING' AND expires_at > now)
   - DB partial UNIQUE index ``uq_accepted_offer_per_order``
   Any zero-row update rolls back the entire transaction and returns 409 Conflict.
4. Offers expire strictly after ``offer_timeout_seconds`` (30s). Late accepts are rejected
   even before the background sweeper fires, and expired orders cascade to the next nearest
   eligible rider with progressive radius expansion.
5. Bonus: route batching (2 compatible orders on 1 route to 1 rider) & surge-aware ranking.
"""

from __future__ import annotations

import asyncio
import logging
import sqlite3
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

from app.config import Settings
from app.db import Database, row_to_dict
from app.errors import AppError
from app.eta import compute_eta
from app.geo import batch_detour_km, haversine_km
from app.location_store import SpatialGridLocationStore
from app.metrics import MetricsRegistry
from app.realtime import RealtimeHub
from app.surge import SurgeTracker

logger = logging.getLogger("tomato_live.dispatch")


@dataclass
class DispatchJob:
    order_id: str
    enqueued_at: float = field(default_factory=time.time)
    reason: str = "ORDER_READY"
    delay_seconds: float = 0.0


class DispatchEngine:
    def __init__(
        self,
        db: Database,
        settings: Settings,
        location_store: SpatialGridLocationStore,
        surge_tracker: SurgeTracker,
        realtime_hub: RealtimeHub,
        metrics: MetricsRegistry,
    ) -> None:
        self.db = db
        self.settings = settings
        self.location_store = location_store
        self.surge_tracker = surge_tracker
        self.realtime_hub = realtime_hub
        self.metrics = metrics

        self._queue: asyncio.Queue[DispatchJob] = asyncio.Queue()
        self._workers: list[asyncio.Task[None]] = []
        self._sweeper_task: asyncio.Task[None] | None = None
        self._delayed_tasks: set[asyncio.Task[None]] = set()
        self._running = False
        self._in_queue: set[str] = set()
        self._in_queue_lock = asyncio.Lock()

    def start(self) -> None:
        if self._running:
            return
        self._running = True
        for i in range(max(1, self.settings.dispatch_workers)):
            task = asyncio.create_task(self._worker_loop(i), name=f"dispatch-worker-{i}")
            self._workers.append(task)
        self._sweeper_task = asyncio.create_task(self._sweeper_loop(), name="dispatch-sweeper")
        logger.info("Started DispatchEngine with %d async workers", len(self._workers))

    async def stop(self) -> None:
        self._running = False
        for task in self._workers:
            task.cancel()
        if self._sweeper_task is not None:
            self._sweeper_task.cancel()
        for t in list(self._delayed_tasks):
            t.cancel()
        all_tasks = list(self._workers) + ([self._sweeper_task] if self._sweeper_task else [])
        await asyncio.gather(*all_tasks, return_exceptions=True)
        self._workers.clear()
        self._sweeper_task = None
        self._delayed_tasks.clear()

    def queue_depth(self) -> int:
        return self._queue.qsize()

    async def enqueue(
        self, order_id: str, reason: str = "ORDER_READY", delay_seconds: float = 0.0
    ) -> None:
        """Non-blocking enqueue for async dispatch processing."""
        if delay_seconds > 0:
            task = asyncio.create_task(self._delayed_enqueue(order_id, reason, delay_seconds))
            self._delayed_tasks.add(task)
            task.add_done_callback(self._delayed_tasks.discard)
            return

        async with self._in_queue_lock:
            if order_id in self._in_queue:
                return
            self._in_queue.add(order_id)
        await self._queue.put(DispatchJob(order_id=order_id, reason=reason))

    async def _delayed_enqueue(self, order_id: str, reason: str, delay_seconds: float) -> None:
        try:
            await asyncio.sleep(delay_seconds)
            if self._running:
                await self.enqueue(order_id, reason=reason, delay_seconds=0.0)
        except asyncio.CancelledError:
            return

    async def wake_waiting_orders(self, limit: int = 10) -> None:
        """Re-enqueue READY unassigned orders without live offers when capacity frees up."""
        rows = self.db.fetch_all(
            """
            SELECT o.id
            FROM orders o
            WHERE o.status = 'READY'
              AND o.rider_id IS NULL
              AND NOT EXISTS (
                  SELECT 1 FROM dispatch_offers f
                  WHERE f.order_id = o.id AND f.status = 'PENDING' AND f.expires_at > ?
              )
            ORDER BY o.surge_multiplier DESC, o.ready_at ASC
            LIMIT ?
            """,
            (time.time(), limit),
        )
        for row in rows:
            await self.enqueue(row["id"], reason="CAPACITY_FREED")

    async def _worker_loop(self, worker_id: int) -> None:
        while self._running:
            try:
                job = await self._queue.get()
            except asyncio.CancelledError:
                break
            try:
                async with self._in_queue_lock:
                    self._in_queue.discard(job.order_id)
                await self._process_job(job)
            except Exception as exc:
                logger.exception(
                    "Dispatch worker %d error on order %s: %s",
                    worker_id,
                    job.order_id,
                    exc,
                )
            finally:
                self._queue.task_done()

    async def _sweeper_loop(self) -> None:
        """Periodically expire timed-out offers (>30s) and reassign orders."""
        interval = max(0.2, self.settings.offer_sweeper_interval_seconds)
        while self._running:
            try:
                expired_orders = await self.expire_overdue_offers()
                for oid in expired_orders:
                    await self.enqueue(oid, reason="OFFER_EXPIRED")
            except asyncio.CancelledError:
                break
            except Exception as exc:
                logger.exception("Offer sweeper error: %s", exc)
            try:
                await asyncio.sleep(interval)
            except asyncio.CancelledError:
                break

    async def expire_overdue_offers(self) -> list[str]:
        """Atomically mark expired PENDING offers and return affected order IDs."""
        now = time.time()
        affected_orders: list[str] = []
        expired_events: list[dict[str, Any]] = []

        async with self.db.async_write_tx() as conn:
            overdue = conn.execute(
                """
                SELECT id, order_id, rider_id
                FROM dispatch_offers
                WHERE status = 'PENDING' AND expires_at <= ?
                """,
                (now,),
            ).fetchall()
            if not overdue:
                return []

            for row in overdue:
                offer_id = row["id"]
                order_id = row["order_id"]
                rider_id = row["rider_id"]
                res = conn.execute(
                    """
                    UPDATE dispatch_offers
                    SET status = 'EXPIRED', responded_at = ?
                    WHERE id = ? AND status = 'PENDING' AND expires_at <= ?
                    """,
                    (now, offer_id, now),
                )
                if res.rowcount == 1:
                    self.db.record_order_event(
                        conn,
                        order_id=order_id,
                        event_type="OFFER_EXPIRED",
                        actor_id=rider_id,
                        actor_role="rider",
                        metadata={"offer_id": offer_id, "rider_id": rider_id},
                        ts=now,
                    )
                    affected_orders.append(order_id)
                    expired_events.append(
                        {"order_id": order_id, "offer_id": offer_id, "rider_id": rider_id}
                    )

        if expired_events:
            self.metrics.inc("offers_expired", len(expired_events))
            for ev in expired_events:
                await self.realtime_hub.publish_order(
                    ev["order_id"],
                    "offer_expired",
                    ev,
                )
        return list(dict.fromkeys(affected_orders))

    def _compute_batch_match(
        self,
        conn: sqlite3.Connection,
        rider_id: str,
        rider_lat: float,
        rider_lng: float,
        new_order: dict[str, Any],
    ) -> tuple[str | None, float]:
        """Return (compatible_order_id, detour_km) if Order 2 fits rider's active route."""
        active_orders = conn.execute(
            """
            SELECT id, pickup_lat, pickup_lng, delivery_lat, delivery_lng
            FROM orders
            WHERE rider_id = ? AND status IN ('READY', 'PICKED_UP')
            """,
            (rider_id,),
        ).fetchall()
        if not active_orders:
            return (None, 0.0)

        p2_lat = float(new_order["pickup_lat"])
        p2_lng = float(new_order["pickup_lng"])
        d2_lat = float(new_order["delivery_lat"])
        d2_lng = float(new_order["delivery_lng"])

        best_order_id: str | None = None
        best_detour = 999.0
        for act in active_orders:
            pickup_gap = haversine_km(
                float(act["pickup_lat"]), float(act["pickup_lng"]), p2_lat, p2_lng
            )
            if pickup_gap > self.settings.batch_max_pickup_km:
                continue
            detour = batch_detour_km(
                rider_lat,
                rider_lng,
                float(act["pickup_lat"]),
                float(act["pickup_lng"]),
                float(act["delivery_lat"]),
                float(act["delivery_lng"]),
                p2_lat,
                p2_lng,
                d2_lat,
                d2_lng,
            )
            if detour <= self.settings.batch_max_detour_km and detour < best_detour:
                best_detour = detour
                best_order_id = str(act["id"])
        if best_order_id is None:
            return (None, 999.0)
        return (best_order_id, round(best_detour, 3))

    async def _process_job(self, job: DispatchJob) -> dict[str, Any] | None:
        started = time.perf_counter()
        now = time.time()

        order = self.db.fetch_one("SELECT * FROM orders WHERE id = ?", (job.order_id,))
        if order is None or order["status"] != "READY" or order.get("rider_id") is not None:
            return None

        # Check if there is already an active non-expired PENDING offer for this order.
        existing_offer = self.db.fetch_one(
            """
            SELECT id, expires_at FROM dispatch_offers
            WHERE order_id = ? AND status = 'PENDING' AND expires_at > ?
            LIMIT 1
            """,
            (job.order_id, now),
        )
        if existing_offer is not None:
            return None

        pickup_lat = float(order["pickup_lat"])
        pickup_lng = float(order["pickup_lng"])
        surge = self.surge_tracker.get_zone_surge(pickup_lat, pickup_lng)
        surge_mult = float(surge["multiplier"])

        # Progressive radius expansion on retries.
        attempts = int(order.get("dispatch_attempts") or 0)
        radius_km = min(
            self.settings.max_search_radius_km,
            max(float(order.get("search_radius_km") or self.settings.default_search_radius_km),
                self.settings.default_search_radius_km * (1.6 ** min(attempts // 2, 4))),
        )

        nearby = self.location_store.find_nearby_online(
            pickup_lat, pickup_lng, radius_km=radius_km, limit=150
        )
        if not nearby and radius_km < self.settings.max_search_radius_km:
            radius_km = self.settings.max_search_radius_km
            nearby = self.location_store.find_nearby_online(
                pickup_lat, pickup_lng, radius_km=radius_km, limit=150
            )

        offer_event: dict[str, Any] | None = None
        should_retry_delay: float | None = None

        async with self.db.async_write_tx() as conn:
            fresh_order = row_to_dict(
                conn.execute("SELECT * FROM orders WHERE id = ?", (job.order_id,)).fetchone()
            )
            if (
                fresh_order is None
                or fresh_order["status"] != "READY"
                or fresh_order.get("rider_id") is not None
            ):
                return None

            still_pending = conn.execute(
                """
                SELECT id FROM dispatch_offers
                WHERE order_id = ? AND status = 'PENDING' AND expires_at > ?
                LIMIT 1
                """,
                (job.order_id, now),
            ).fetchone()
            if still_pending is not None:
                return None

            tried_rows = conn.execute(
                """
                SELECT DISTINCT rider_id FROM dispatch_offers
                WHERE order_id = ? AND status IN ('REJECTED', 'EXPIRED', 'PENDING')
                """,
                (job.order_id,),
            ).fetchall()
            excluded_riders = {str(r["rider_id"]) for r in tried_rows}

            if not nearby:
                conn.execute(
                    "UPDATE orders SET delay_reason = 'NO_RIDERS_AVAILABLE', search_radius_km = ?, updated_at = ? WHERE id = ?",
                    (radius_km, now, job.order_id),
                )
                should_retry_delay = 2.0
            else:
                rider_ids = [r.rider_id for r in nearby]
                placeholders = ",".join("?" for _ in rider_ids)
                db_riders = {
                    str(r["id"]): dict(r)
                    for r in conn.execute(
                        f"SELECT id, capacity, active_load, status FROM riders WHERE id IN ({placeholders})",
                        tuple(rider_ids),
                    ).fetchall()
                }
                pending_counts = {
                    str(r["rider_id"]): int(r["cnt"])
                    for r in conn.execute(
                        f"""
                        SELECT rider_id, COUNT(*) AS cnt
                        FROM dispatch_offers
                        WHERE status = 'PENDING' AND expires_at > ? AND rider_id IN ({placeholders})
                        GROUP BY rider_id
                        """,
                        (now, *rider_ids),
                    ).fetchall()
                }

                # First pass: exclude riders who already rejected/expired on this order.
                # If all riders were tried and we're at max radius, allow a second round.
                def _score_candidates(skip_excluded: bool) -> list[tuple[float, Any, str | None, float]]:
                    scored: list[tuple[float, Any, str | None, float]] = []
                    for cand in nearby:
                        if skip_excluded and cand.rider_id in excluded_riders:
                            continue
                        info = db_riders.get(cand.rider_id)
                        if info is None:
                            continue
                        capacity = int(info["capacity"])
                        active_load = int(info["active_load"])
                        if active_load >= capacity:
                            continue
                        pending = pending_counts.get(cand.rider_id, 0)
                        if active_load + pending >= capacity:
                            continue

                        batch_order_id: str | None = None
                        detour_km = 0.0
                        # Lower score = better candidate.
                        score = cand.distance_km
                        # Small preference for completely free riders unless batch match is strong.
                        if active_load > 0:
                            batch_order_id, detour_km = self._compute_batch_match(
                                conn, cand.rider_id, cand.lat, cand.lng, fresh_order
                            )
                            if batch_order_id is not None:
                                # Reward compatible route batching!
                                score = detour_km * 0.85 - 0.25
                            else:
                                # Still eligible if rider has capacity, lightly penalized vs free rider.
                                score += 1.6

                        # Surge-aware weighting favors closer riders aggressively during high demand.
                        if surge_mult > 1.0:
                            score -= 0.08 * (surge_mult - 1.0)
                        # Slight load balancing for pending offers.
                        score += pending * 0.35

                        scored.append((score, cand, batch_order_id, detour_km))
                    scored.sort(key=lambda t: (t[0], t[1].distance_km))
                    return scored

                candidates = _score_candidates(skip_excluded=True)
                if not candidates and excluded_riders:
                    # Try relaxed retry if no fresh riders are left (except recently rejected).
                    recent_pending_only = conn.execute(
                        "SELECT DISTINCT rider_id FROM dispatch_offers WHERE order_id = ? AND status = 'PENDING' AND expires_at > ?",
                        (job.order_id, now),
                    ).fetchall()
                    if not recent_pending_only and radius_km < self.settings.max_search_radius_km:
                        # Bump radius immediately and retry.
                        next_rad = min(self.settings.max_search_radius_km, radius_km * 1.8)
                        conn.execute(
                            "UPDATE orders SET search_radius_km = ?, delay_reason = 'OFFER_TIMEOUT_CASCADE', updated_at = ? WHERE id = ?",
                            (next_rad, now, job.order_id),
                        )
                        should_retry_delay = 0.5
                    else:
                        conn.execute(
                            "UPDATE orders SET delay_reason = 'NO_RIDERS_AVAILABLE', updated_at = ? WHERE id = ?",
                            (now, job.order_id),
                        )
                        should_retry_delay = 2.0
                elif not candidates:
                    conn.execute(
                        "UPDATE orders SET delay_reason = 'NO_RIDERS_AVAILABLE', updated_at = ? WHERE id = ?",
                        (now, job.order_id),
                    )
                    should_retry_delay = 2.0
                else:
                    best_score, winner, batch_with_id, detour_km = candidates[0]
                    offer_id = f"off_{uuid.uuid4().hex[:12]}"
                    expires_at = now + self.settings.offer_timeout_seconds
                    conn.execute(
                        """
                        INSERT INTO dispatch_offers (
                            id, order_id, rider_id, status, distance_km, score,
                            batch_with_order_id, surge_multiplier, offered_at, expires_at
                        ) VALUES (?, ?, ?, 'PENDING', ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            offer_id,
                            job.order_id,
                            winner.rider_id,
                            winner.distance_km,
                            round(best_score, 4),
                            batch_with_id,
                            surge_mult,
                            now,
                            expires_at,
                        ),
                    )
                    conn.execute(
                        """
                        UPDATE orders
                        SET dispatch_attempts = dispatch_attempts + 1,
                            search_radius_km = ?,
                            surge_multiplier = ?,
                            delay_reason = CASE
                                WHEN delay_reason IN ('NO_RIDERS_AVAILABLE') THEN 'NONE'
                                ELSE delay_reason
                            END,
                            updated_at = ?
                        WHERE id = ?
                        """,
                        (radius_km, surge_mult, now, job.order_id),
                    )
                    self.db.record_order_event(
                        conn,
                        order_id=job.order_id,
                        event_type="OFFER_SENT",
                        actor_id="dispatch_worker",
                        actor_role="system",
                        metadata={
                            "offer_id": offer_id,
                            "rider_id": winner.rider_id,
                            "distance_km": winner.distance_km,
                            "expires_at": expires_at,
                            "batch_with_order_id": batch_with_id,
                            "detour_km": detour_km if batch_with_id else None,
                            "surge_multiplier": surge_mult,
                            "dispatch_reason": job.reason,
                        },
                        ts=now,
                    )
                    offer_event = {
                        "offer_id": offer_id,
                        "order_id": job.order_id,
                        "rider_id": winner.rider_id,
                        "distance_km": winner.distance_km,
                        "expires_at": expires_at,
                        "timeout_seconds": self.settings.offer_timeout_seconds,
                        "batch_with_order_id": batch_with_id,
                        "surge_multiplier": surge_mult,
                    }

        if should_retry_delay is not None:
            await self.enqueue(job.order_id, reason="RETRY_NO_RIDER", delay_seconds=should_retry_delay)
            return None

        if offer_event is not None:
            self.metrics.inc("offers_sent")
            self.metrics.observe_dispatch_ms((time.perf_counter() - started) * 1000.0)
            await self.realtime_hub.publish_order(job.order_id, "offer_sent", offer_event)
        return offer_event

    async def accept_offer(self, rider_id: str, offer_id: str) -> dict[str, Any]:
        """Atomically accept a dispatch offer with 3-layer race protection."""
        now = time.time()
        assigned_order: dict[str, Any] | None = None
        batch_id: str | None = None

        async with self.db.async_write_tx() as conn:
            offer = row_to_dict(
                conn.execute("SELECT * FROM dispatch_offers WHERE id = ?", (offer_id,)).fetchone()
            )
            if offer is None:
                raise AppError(404, "OFFER_NOT_FOUND", f"Offer '{offer_id}' not found")

            if offer["rider_id"] != rider_id:
                raise AppError(
                    403,
                    "FORBIDDEN",
                    "This offer does not belong to the authenticated rider",
                )

            order_id = str(offer["order_id"])

            if offer["status"] == "ACCEPTED":
                self.metrics.inc("race_conflicts_prevented")
                raise AppError(
                    409,
                    "OFFER_ALREADY_ACCEPTED",
                    "Offer has already been accepted",
                    details={"offer_id": offer_id, "order_id": order_id},
                )
            if offer["status"] == "EXPIRED":
                self.metrics.inc("race_conflicts_prevented")
                raise AppError(
                    409,
                    "OFFER_EXPIRED",
                    "Offer has expired after the 30-second acceptance window",
                    details={"offer_id": offer_id, "order_id": order_id},
                )
            if offer["status"] in {"REJECTED", "CANCELLED"}:
                self.metrics.inc("race_conflicts_prevented")
                raise AppError(
                    409,
                    "OFFER_UNAVAILABLE",
                    f"Offer is no longer active (status={offer['status']})",
                    details={"offer_id": offer_id, "status": offer["status"]},
                )

            # Strict timeout enforcement even before sweeper marks it expired.
            if float(offer["expires_at"]) <= now:
                conn.execute(
                    "UPDATE dispatch_offers SET status = 'EXPIRED', responded_at = ? WHERE id = ? AND status = 'PENDING'",
                    (now, offer_id),
                )
                self.db.record_order_event(
                    conn,
                    order_id=order_id,
                    event_type="OFFER_EXPIRED_ON_LATE_ACCEPT",
                    actor_id=rider_id,
                    actor_role="rider",
                    metadata={"offer_id": offer_id, "late_by_seconds": round(now - float(offer["expires_at"]), 2)},
                    ts=now,
                )
                self.metrics.inc("offers_expired")
                self.metrics.inc("race_conflicts_prevented")
                # Trigger immediate reassignment after releasing tx lock!
                late_order_id = order_id
                late_exc = AppError(
                    409,
                    "OFFER_EXPIRED",
                    "Offer acceptance window has expired",
                    details={
                        "offer_id": offer_id,
                        "order_id": order_id,
                        "expired_at": offer["expires_at"],
                    },
                )
                # Commit the EXPIRED status cleanly, then raise outside tx below.
                late_exc.details["_requeue_order"] = late_order_id
                assigned_order = {"__late_error__": late_exc}
            else:
                # Check order state & uniqueness guard.
                order = row_to_dict(
                    conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
                )
                if order is None:
                    raise AppError(404, "ORDER_NOT_FOUND", f"Order '{order_id}' not found")
                if order["status"] != "READY":
                    self.metrics.inc("race_conflicts_prevented")
                    raise AppError(
                        409,
                        "ORDER_NOT_DISPATCHABLE",
                        f"Order is in status '{order['status']}' and cannot be accepted",
                        details={"order_id": order_id, "status": order["status"]},
                    )
                if order.get("rider_id") is not None:
                    conn.execute(
                        "UPDATE dispatch_offers SET status = 'CANCELLED', responded_at = ? WHERE id = ?",
                        (now, offer_id),
                    )
                    self.metrics.inc("race_conflicts_prevented")
                    raise AppError(
                        409,
                        "ORDER_ALREADY_ASSIGNED",
                        "Order has already been assigned to another rider",
                        details={"order_id": order_id},
                    )

                # Step 1: Atomic rider capacity claim (active_load < capacity).
                cap_res = conn.execute(
                    """
                    UPDATE riders
                    SET active_load = active_load + 1
                    WHERE id = ? AND active_load < capacity
                    """,
                    (rider_id,),
                )
                if cap_res.rowcount != 1:
                    self.metrics.inc("race_conflicts_prevented")
                    raise AppError(
                        409,
                        "RIDER_AT_CAPACITY",
                        "Rider has reached maximum concurrent order capacity",
                        details={"rider_id": rider_id},
                    )

                # Step 2: Atomic offer claim (backed by partial UNIQUE index on order_id).
                try:
                    off_res = conn.execute(
                        """
                        UPDATE dispatch_offers
                        SET status = 'ACCEPTED', responded_at = ?
                        WHERE id = ? AND status = 'PENDING' AND expires_at > ?
                        """,
                        (now, offer_id, now),
                    )
                except sqlite3.IntegrityError as exc:
                    self.metrics.inc("race_conflicts_prevented")
                    raise AppError(
                        409,
                        "ORDER_ALREADY_ASSIGNED",
                        "Order was simultaneously assigned to another rider",
                        details={"order_id": order_id},
                    ) from exc

                if off_res.rowcount != 1:
                    # Roll back capacity increment by raising inside tx!
                    self.metrics.inc("race_conflicts_prevented")
                    raise AppError(
                        409,
                        "OFFER_EXPIRED",
                        "Offer is no longer pending or has expired",
                        details={"offer_id": offer_id},
                    )

                # Determine batch_id if rider already holds an active order on a compatible route.
                batch_partner_id = offer.get("batch_with_order_id")
                if batch_partner_id:
                    partner = row_to_dict(
                        conn.execute(
                            "SELECT id, batch_id, rider_id, status FROM orders WHERE id = ?",
                            (batch_partner_id,),
                        ).fetchone()
                    )
                    if (
                        partner is not None
                        and partner.get("rider_id") == rider_id
                        and partner["status"] in {"READY", "PICKED_UP"}
                    ):
                        batch_id = partner.get("batch_id") or f"batch_{uuid.uuid4().hex[:10]}"
                        conn.execute(
                            "UPDATE orders SET batch_id = ?, updated_at = ? WHERE id = ?",
                            (batch_id, now, partner["id"]),
                        )

                # Step 3: Atomic order assignment (WHERE status='READY' AND rider_id IS NULL).
                ord_res = conn.execute(
                    """
                    UPDATE orders
                    SET rider_id = ?, assigned_at = ?, batch_id = COALESCE(?, batch_id),
                        delay_reason = 'NONE', updated_at = ?, version = version + 1
                    WHERE id = ? AND status = 'READY' AND rider_id IS NULL
                    """,
                    (rider_id, now, batch_id, now, order_id),
                )
                if ord_res.rowcount != 1:
                    self.metrics.inc("race_conflicts_prevented")
                    raise AppError(
                        409,
                        "ORDER_ALREADY_ASSIGNED",
                        "Order was already assigned concurrently",
                        details={"order_id": order_id},
                    )

                # Cancel any other pending offers for this order.
                conn.execute(
                    """
                    UPDATE dispatch_offers
                    SET status = 'CANCELLED', responded_at = ?
                    WHERE order_id = ? AND id != ? AND status = 'PENDING'
                    """,
                    (now, order_id, offer_id),
                )

                self.db.record_order_event(
                    conn,
                    order_id=order_id,
                    event_type="RIDER_ASSIGNED",
                    from_status="READY",
                    to_status="READY",
                    actor_id=rider_id,
                    actor_role="rider",
                    metadata={
                        "offer_id": offer_id,
                        "rider_id": rider_id,
                        "batch_id": batch_id,
                        "batch_with_order_id": batch_partner_id if batch_id else None,
                    },
                    ts=now,
                )
                assigned_order = row_to_dict(
                    conn.execute("SELECT * FROM orders WHERE id = ?", (order_id,)).fetchone()
                )

        # Handle late-accept expiration committed cleanly above.
        if assigned_order is not None and "__late_error__" in assigned_order:
            late_exc: AppError = assigned_order["__late_error__"]
            requeue_id = late_exc.details.pop("_requeue_order", None)
            if requeue_id:
                await self.enqueue(requeue_id, reason="LATE_ACCEPT_EXPIRED")
            raise late_exc

        assert assigned_order is not None
        self.metrics.inc("offers_accepted")
        if batch_id is not None:
            self.metrics.inc("batched_assignments")

        eta_info = compute_eta(assigned_order, self.location_store, self.surge_tracker)
        if eta_info["eta_seconds"] is not None:
            with self.db.write_tx() as conn:
                conn.execute(
                    "UPDATE orders SET eta_seconds = ? WHERE id = ?",
                    (eta_info["eta_seconds"], assigned_order["id"]),
                )
            assigned_order["eta_seconds"] = eta_info["eta_seconds"]

        rider_state = self.location_store.get_rider_state(rider_id)
        rider_loc = (
            {
                "lat": rider_state.lat,
                "lng": rider_state.lng,
                "heading": rider_state.heading,
                "speed_kmh": rider_state.speed_kmh,
                "status": rider_state.status,
            }
            if rider_state
            else None
        )
        await self.realtime_hub.publish_order(
            assigned_order["id"],
            "rider_assigned",
            {
                "order_id": assigned_order["id"],
                "rider_id": rider_id,
                "offer_id": offer_id,
                "batch_id": batch_id,
                "eta_seconds": eta_info["eta_seconds"],
                "eta_minutes": eta_info["eta_minutes"],
                "rider_location": rider_loc,
            },
        )
        return {
            "offer_id": offer_id,
            "order_id": assigned_order["id"],
            "rider_id": rider_id,
            "status": "ACCEPTED",
            "batch_id": batch_id,
            "is_batched": batch_id is not None,
            "eta_seconds": eta_info["eta_seconds"],
            "eta_minutes": eta_info["eta_minutes"],
            "order": {
                "id": assigned_order["id"],
                "status": assigned_order["status"],
                "total": round(float(assigned_order["total"]), 2),
                "rider_id": rider_id,
                "batch_id": batch_id,
            },
        }

    async def reject_offer(self, rider_id: str, offer_id: str) -> dict[str, Any]:
        now = time.time()
        order_id: str | None = None
        async with self.db.async_write_tx() as conn:
            offer = row_to_dict(
                conn.execute("SELECT * FROM dispatch_offers WHERE id = ?", (offer_id,)).fetchone()
            )
            if offer is None:
                raise AppError(404, "OFFER_NOT_FOUND", f"Offer '{offer_id}' not found")
            if offer["rider_id"] != rider_id:
                raise AppError(403, "FORBIDDEN", "This offer does not belong to the rider")
            if offer["status"] != "PENDING":
                raise AppError(
                    409,
                    "OFFER_UNAVAILABLE",
                    f"Offer cannot be rejected from status '{offer['status']}'",
                )
            order_id = str(offer["order_id"])
            conn.execute(
                "UPDATE dispatch_offers SET status = 'REJECTED', responded_at = ? WHERE id = ?",
                (now, offer_id),
            )
            self.db.record_order_event(
                conn,
                order_id=order_id,
                event_type="OFFER_REJECTED",
                actor_id=rider_id,
                actor_role="rider",
                metadata={"offer_id": offer_id},
                ts=now,
            )

        self.metrics.inc("offers_rejected")
        if order_id:
            await self.realtime_hub.publish_order(
                order_id,
                "offer_rejected",
                {"order_id": order_id, "offer_id": offer_id, "rider_id": rider_id},
            )
            await self.enqueue(order_id, reason="OFFER_REJECTED")
        return {"offer_id": offer_id, "order_id": order_id, "status": "REJECTED"}
