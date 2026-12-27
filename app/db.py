"""SQLite WAL database layer with serialized atomic IMMEDIATE transactions.

Design note:
- Reads use fast concurrent connections (WAL allows unlimited readers alongside a writer).
- Writes acquire an async+thread lock and open ``BEGIN IMMEDIATE`` transactions, ensuring
  zero SQLITE_BUSY races under parallel dispatch workers and concurrent HTTP requests.
- Partial UNIQUE index ``uq_accepted_offer_per_order`` guarantees at the database level
  that an order can NEVER have more than one accepted offer.
"""

from __future__ import annotations

import asyncio
import json
import sqlite3
import threading
import time
from contextlib import asynccontextmanager, contextmanager
from typing import Any, AsyncIterator, Iterator

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS users (
    id TEXT PRIMARY KEY,
    email TEXT UNIQUE,
    password_hash TEXT NOT NULL,
    role TEXT NOT NULL CHECK(role IN ('customer', 'restaurant', 'rider', 'admin')),
    name TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS restaurants (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    lat REAL NOT NULL,
    lng REAL NOT NULL,
    avg_prep_seconds INTEGER NOT NULL DEFAULT 360,
    is_open INTEGER NOT NULL DEFAULT 1,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS riders (
    id TEXT PRIMARY KEY,
    name TEXT NOT NULL,
    capacity INTEGER NOT NULL DEFAULT 2 CHECK(capacity >= 1),
    active_load INTEGER NOT NULL DEFAULT 0 CHECK(active_load >= 0 AND active_load <= capacity),
    status TEXT NOT NULL DEFAULT 'ONLINE' CHECK(status IN ('ONLINE', 'OFFLINE')),
    lat REAL,
    lng REAL,
    heading REAL DEFAULT 0.0,
    speed_kmh REAL DEFAULT 22.0,
    last_seen REAL,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS orders (
    id TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL,
    restaurant_id TEXT NOT NULL,
    rider_id TEXT,
    status TEXT NOT NULL CHECK(status IN ('PLACED', 'ACCEPTED', 'READY', 'PICKED_UP', 'DELIVERED', 'CANCELLED')),
    payment_status TEXT NOT NULL DEFAULT 'PENDING' CHECK(payment_status IN ('PENDING', 'PAID', 'FAILED', 'REFUNDED')),
    payment_event_id TEXT,
    items_json TEXT NOT NULL,
    base_total REAL NOT NULL,
    surge_multiplier REAL NOT NULL DEFAULT 1.0,
    surge_fee REAL NOT NULL DEFAULT 0.0,
    total REAL NOT NULL,
    pickup_lat REAL NOT NULL,
    pickup_lng REAL NOT NULL,
    delivery_lat REAL NOT NULL,
    delivery_lng REAL NOT NULL,
    delivery_address TEXT NOT NULL DEFAULT '',
    eta_seconds INTEGER,
    batch_id TEXT,
    delay_reason TEXT NOT NULL DEFAULT 'NONE',
    dispatch_attempts INTEGER NOT NULL DEFAULT 0,
    search_radius_km REAL NOT NULL DEFAULT 5.0,
    version INTEGER NOT NULL DEFAULT 1,
    notes TEXT NOT NULL DEFAULT '',
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL,
    accepted_at REAL,
    ready_at REAL,
    assigned_at REAL,
    picked_up_at REAL,
    delivered_at REAL,
    cancelled_at REAL
);

CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status);
CREATE INDEX IF NOT EXISTS idx_orders_customer ON orders(customer_id);
CREATE INDEX IF NOT EXISTS idx_orders_restaurant ON orders(restaurant_id);
CREATE INDEX IF NOT EXISTS idx_orders_rider ON orders(rider_id);
CREATE INDEX IF NOT EXISTS idx_orders_batch ON orders(batch_id);
CREATE INDEX IF NOT EXISTS idx_orders_created_at ON orders(created_at);

CREATE TABLE IF NOT EXISTS order_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    order_id TEXT NOT NULL,
    event_type TEXT NOT NULL,
    from_status TEXT,
    to_status TEXT,
    actor_id TEXT,
    actor_role TEXT,
    metadata_json TEXT NOT NULL DEFAULT '{}',
    created_at REAL NOT NULL,
    FOREIGN KEY(order_id) REFERENCES orders(id)
);

CREATE INDEX IF NOT EXISTS idx_order_events_order ON order_events(order_id, created_at);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    idempotency_key TEXT PRIMARY KEY,
    actor_id TEXT NOT NULL,
    request_hash TEXT NOT NULL,
    order_id TEXT NOT NULL,
    status_code INTEGER NOT NULL,
    response_json TEXT NOT NULL,
    created_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS processed_webhooks (
    event_id TEXT PRIMARY KEY,
    event_type TEXT NOT NULL,
    order_id TEXT,
    payload_json TEXT NOT NULL,
    processed_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS dispatch_offers (
    id TEXT PRIMARY KEY,
    order_id TEXT NOT NULL,
    rider_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK(status IN ('PENDING', 'ACCEPTED', 'REJECTED', 'EXPIRED', 'CANCELLED')),
    distance_km REAL NOT NULL,
    score REAL NOT NULL,
    batch_with_order_id TEXT,
    surge_multiplier REAL NOT NULL DEFAULT 1.0,
    offered_at REAL NOT NULL,
    expires_at REAL NOT NULL,
    responded_at REAL,
    FOREIGN KEY(order_id) REFERENCES orders(id),
    FOREIGN KEY(rider_id) REFERENCES riders(id)
);

-- Database-level guarantee: an order can have AT MOST ONE accepted offer ever.
CREATE UNIQUE INDEX IF NOT EXISTS uq_accepted_offer_per_order
ON dispatch_offers(order_id)
WHERE status = 'ACCEPTED';

-- Prevent duplicate active PENDING offers for the same (order, rider) pair.
CREATE UNIQUE INDEX IF NOT EXISTS uq_pending_offer_order_rider
ON dispatch_offers(order_id, rider_id)
WHERE status = 'PENDING';

CREATE INDEX IF NOT EXISTS idx_offers_rider_status ON dispatch_offers(rider_id, status);
CREATE INDEX IF NOT EXISTS idx_offers_order_status ON dispatch_offers(order_id, status);
CREATE INDEX IF NOT EXISTS idx_offers_pending_expiry ON dispatch_offers(status, expires_at);

CREATE TABLE IF NOT EXISTS rider_location_history (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    rider_id TEXT NOT NULL,
    lat REAL NOT NULL,
    lng REAL NOT NULL,
    heading REAL DEFAULT 0.0,
    speed_kmh REAL DEFAULT 0.0,
    recorded_at REAL NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_rider_loc_hist ON rider_location_history(rider_id, recorded_at);
"""


def row_to_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
    if row is None:
        return None
    return {k: row[k] for k in row.keys()}


class Database:
    def __init__(self, path: str) -> None:
        self.path = path
        self._thread_lock = threading.RLock()
        self._async_lock = asyncio.Lock()
        self._write_conn: sqlite3.Connection | None = None
        self._local = threading.local()
        self._read_conns: list[sqlite3.Connection] = []

    def _configure_conn(self, conn: sqlite3.Connection) -> None:
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA synchronous=NORMAL;")
        conn.execute("PRAGMA busy_timeout=15000;")
        conn.execute("PRAGMA foreign_keys=ON;")
        conn.execute("PRAGMA temp_store=MEMORY;")

    def init(self) -> None:
        with self._thread_lock:
            self._write_conn = sqlite3.connect(
                self.path,
                check_same_thread=False,
                isolation_level=None,
                timeout=15.0,
            )
            self._configure_conn(self._write_conn)
            self._write_conn.executescript(SCHEMA_SQL)

    def close(self) -> None:
        with self._thread_lock:
            for rconn in self._read_conns:
                try:
                    rconn.close()
                except Exception:
                    pass
            self._read_conns.clear()
            self._local = threading.local()
            if self._write_conn is not None:
                self._write_conn.close()
                self._write_conn = None

    def _read_conn(self) -> sqlite3.Connection:
        conn = getattr(self._local, "conn", None)
        if conn is None:
            conn = sqlite3.connect(
                self.path,
                check_same_thread=False,
                isolation_level=None,
                timeout=15.0,
            )
            self._configure_conn(conn)
            self._local.conn = conn
            with self._thread_lock:
                self._read_conns.append(conn)
        return conn

    def fetch_one(self, sql: str, params: tuple[Any, ...] = ()) -> dict[str, Any] | None:
        cur = self._read_conn().execute(sql, params)
        return row_to_dict(cur.fetchone())

    def fetch_all(self, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
        cur = self._read_conn().execute(sql, params)
        return [dict(r) for r in cur.fetchall()]

    @contextmanager
    def write_tx(self) -> Iterator[sqlite3.Connection]:
        """Thread-safe atomic BEGIN IMMEDIATE transaction."""
        with self._thread_lock:
            if self._write_conn is None:
                raise RuntimeError("Database is not initialized")
            conn = self._write_conn
            conn.execute("BEGIN IMMEDIATE;")
            try:
                yield conn
                conn.execute("COMMIT;")
            except Exception:
                conn.execute("ROLLBACK;")
                raise

    @asynccontextmanager
    async def async_write_tx(self) -> AsyncIterator[sqlite3.Connection]:
        """Async-friendly wrapper around the serialized BEGIN IMMEDIATE transaction."""
        async with self._async_lock:
            with self.write_tx() as conn:
                yield conn

    def record_order_event(
        self,
        conn: sqlite3.Connection,
        order_id: str,
        event_type: str,
        from_status: str | None = None,
        to_status: str | None = None,
        actor_id: str | None = None,
        actor_role: str | None = None,
        metadata: dict[str, Any] | None = None,
        ts: float | None = None,
    ) -> None:
        conn.execute(
            """
            INSERT INTO order_events (
                order_id, event_type, from_status, to_status,
                actor_id, actor_role, metadata_json, created_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                order_id,
                event_type,
                from_status,
                to_status,
                actor_id,
                actor_role,
                json.dumps(metadata or {}),
                ts if ts is not None else time.time(),
            ),
        )
