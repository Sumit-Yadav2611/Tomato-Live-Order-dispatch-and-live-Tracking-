# Tomato Live — Order Dispatch & Live Tracking Backend

High-concurrency backend for **50,000+ orders/day** city-wide food delivery dispatch, real-time GPS tracking with dynamic ETA, cryptographically verified payment webhooks, grounded tool-calling AI support, route batching, surge-aware assignment, and sliding-window rate limiting.

- **Live Production URL (Railway)**: https://tomato-live-api-production-09c031f5.up.railway.app
- **Interactive Control Room Dashboard**: `GET /` (Leaflet dark map, live SSE ticker, surge heatmap, AI support tester, one-click mini-demo)
- **OpenAPI / Swagger Docs**: `GET /docs` · `GET /redoc` · `GET /openapi.json`

---

## Architecture

```mermaid
flowchart LR
    C[Customer / Restaurant / Rider] --> RL[Rate Limiter + Auth Middleware]
    PG[Payment Provider] -->|HMAC-SHA256 Webhook| API[FastAPI Order & Rider API]
    RL --> API

    API -->|Idempotent CAS writes| DB[(SQLite WAL + Partial UNIQUE Index)]
    API -->|O(1) cell update| GEO[Spatial Grid Location Store]
    GEO -->|1s batched flush| DB
    API -->|Enqueue READY job| Q[Async Dispatch Queue]

    Q --> W1[Dispatch Worker Pool]
    W1 -->|Nearest + Batch + Surge Score| GEO
    W1 -->|Atomic offer write| DB
    SW[30s Timeout Sweeper] -->|Expire + Cascade| DB
    SW --> Q

    API --> HUB[Realtime Pub/Sub Hub]
    W1 --> HUB
    HUB -->|SSE / WebSocket| TRACK[Live Tracking + Dynamic ETA]
    API --> AI[Grounded Tool-Calling AI Support]
    AI --> DB
    AI --> GEO
```

### Core Guarantees (Walkthrough Answers)

#### 1. How do we prevent double assignment under parallel dispatch?
Three independent defense layers enforce the invariant:
1. **Async Queue Isolation**: `POST /api/orders/{id}/status` (`READY`) never dispatches inside the HTTP request. It commits the state transition and pushes a job to `asyncio.Queue` drained by dedicated async worker tasks.
2. **Atomic Multi-Predicate Transaction (`BEGIN IMMEDIATE`)**: Accepting an offer (`POST /api/riders/{id}/offers/{offerId}/accept`) executes all three conditional guards inside one serialized transaction:
   - `UPDATE riders SET active_load = active_load + 1 WHERE id = ? AND active_load < capacity`
   - `UPDATE dispatch_offers SET status = 'ACCEPTED' WHERE id = ? AND status = 'PENDING' AND expires_at > now`
   - `UPDATE orders SET rider_id = ?, version = version + 1 WHERE id = ? AND status = 'READY' AND rider_id IS NULL`
   If **any** statement affects `0` rows, the entire transaction rolls back cleanly and returns `409 Conflict`.
3. **Database-Level Partial UNIQUE Index**:
   ```sql
   CREATE UNIQUE INDEX uq_accepted_offer_per_order
   ON dispatch_offers(order_id) WHERE status = 'ACCEPTED';
   ```
   Even a hypothetical bug in application code cannot insert two accepted offers for the same order.

#### 2. What happens when a rider accepts after the 30-second timeout?
- Both the background **timeout sweeper** (`0.5s` tick) and the **accept endpoint** enforce `expires_at > now`.
- Even if a rider submits an accept request **1ms after timeout** (before the sweeper runs), the endpoint marks the offer `EXPIRED` atomically, records `OFFER_EXPIRED_ON_LATE_ACCEPT` in the audit timeline, **immediately re-enqueues the order** for the next nearest eligible rider (with progressive radius expansion: `5km → 8km → 12.8km → 25km`), and responds with `409 OFFER_EXPIRED`.

#### 3. How do rider location writes scale (50,000 orders/day)?
- **50k orders/day** ≈ 1,500–2,000 concurrent active riders during dinner peak. At **1 ping every 5s**, that's **300–400 writes/sec** sustained (~1,500/sec burst).
- The hot path (`POST /api/riders/{id}/location`) **never blocks on disk I/O**:
  1. Updates the rider's in-memory `~1km` spatial grid cell in **O(1)** time.
  2. Smooths speed via EMA and pushes live `rider_location` + recomputed ETA directly to SSE/WebSocket subscribers.
  3. Buffers dirty coordinates and flushes them to the DB in a **single batched `executemany` transaction once per second**.
- Production deployment swaps the same `LocationStore` interface to **Redis GEOADD / GEOSEARCH** via `REDIS_URL`.
- Silent riders (`> 60s` since last ping) are automatically evicted from the dispatchable spatial index by the offline reaper and reflected immediately on reads.

---

## Requirements Matrix

| Area | Implementation |
| --- | --- |
| **M1 Auth & Roles** | HS256 JWT (`customer`, `restaurant`, `rider`, `admin`), strict Pydantic v2 validation, unified error envelope `{error: {code, message, details, request_id}}` |
| **M2 State Machine & Idempotency** | `PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED` (+ cancellation rules), CAS updates, `order_events` audit log, `Idempotency-Key` with SHA-256 request hash check |
| **M3 Rider Locations** | O(1) spatial grid index + batched 1s write-behind flush, exact Haversine nearest search, 60s offline detection reaper |
| **M4 Dispatch** | Async queue + 4 workers, 30s offer timeout + cascading reassignment + radius expansion, 3-layer zero double-assignment & capacity guarantee |
| **M5 Live Tracking & ETA** | SSE (`GET /api/orders/{id}/track`) + WebSocket (`WS /ws/orders/{id}`), leg-aware ETA with road factor (`1.28x`), EMA rider speed, and surge traffic adjustment |
| **M6 Payments** | Raw-body HMAC-SHA256 `X-Signature: t=...,v1=...` check (constant-time), ±300s replay window, idempotent `processed_webhooks`, amount validation, payment gate before `ACCEPTED` |
| **M7 AI Support** | `POST /api/support/ask` with real tool calls (`get_order_snapshot`, `get_order_timeline`, `get_dispatch_attempts`, `get_rider_live_location`, `get_zone_surge_status`, `classify_delay_reason`), optional Gemini layer with status-grounding verifier, ops triage at `GET /api/ops/delays` |
| **Bonus: Route Batching** | Automatically pairs 2 compatible orders (pickup ≤ 1.8km, detour ≤ 3.0km) onto 1 rider route with shared `batch_id` |
| **Bonus: Surge Assignment** | Live 2km zone demand/supply heatmap (`GET /api/ops/surge`) boosting dispatch priority & ETA traffic factor |
| **Bonus: Rate Limiting** | Sliding-window middleware with `X-RateLimit-*` & `Retry-After` headers and consistent `429 RATE_LIMITED` JSON |
| **G1 Tests** | Full async pytest integration suite including parallel accept races, capacity races, timeout cascades, webhook attacks, SSE tracking, AI grounding, batching, surge, and rate limits |
| **G2 Simulator** | `scripts/simulator.py` — 100 moving riders + 200+ concurrent orders with full invariant report |

---

## Required API Contract & Test Hooks

| Method & Path | Purpose |
| --- | --- |
| `POST /api/eval/actors` | Test hook (gated by `ENABLE_EVAL_HOOKS=true`). Body `{riders, restaurants, customers, near: {lat, lng}, rider_capacity}` → returns `{riders: [{id, token, capacity}], restaurants: [{id, token}], customers: [{id, token}]}` |
| `POST /api/orders` | Create order (supports `Idempotency-Key` header). Returns order JSON with `id`, `status`, `total` |
| `POST /api/orders/{id}/status` | Legal state transitions (`READY` enqueues async dispatch) |
| `GET /api/orders/{id}` | Full order JSON (`id`, `status`, `total`, ETA, rider location, timeline) |
| `GET /api/orders/{id}/track` | Live tracking **SSE** stream (`snapshot`, `status_changed`, `offer_sent`, `rider_assigned`, `rider_location`, `heartbeat`) |
| `WS /ws/orders/{id}` | Live tracking **WebSocket** (pass `?token=<jwt>` or `Authorization: Bearer <jwt>`) |
| `POST /api/riders/{id}/location` | High-frequency GPS ping ingestion |
| `GET /api/riders/{id}/offers` | Returns `{"offers": [{"offer_id", "order_id", ...}]}` |
| `POST /api/riders/{id}/offers/{offerId}/accept` | Atomic race-proof offer acceptance |
| `POST /api/riders/{id}/offers/{offerId}/reject` | Explicit decline (cascades immediately to next rider) |
| `POST /api/payments/webhook` | Signed webhook (`X-Signature: t=<unix>,v1=<hex HMAC-SHA256(secret, t + "." + raw_body)>`), secret `whsec_aiopen_r2_test` |
| `POST /api/support/ask` | Grounded tool-calling AI support & delay classifier |
| `GET /api/ops/metrics` | Live latency percentiles, batch rate, and DB invariant checks (`duplicate_assignments_in_db: 0`) |
| `GET /api/ops/surge` | Live surge zone multipliers |
| `GET /api/ops/delays` | Aggregated ops delay triage |
| `GET /api/ops/batches` | Active batched routes |
| `GET /docs` | Interactive OpenAPI Swagger UI |

---

## Quick Start

```bash
python -m venv .venv
# Windows
.venv\Scripts\activate
# Linux / macOS
source .venv/bin/activate

pip install -r requirements.txt
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

Open:
- Live Control Room: http://localhost:8000/
- OpenAPI Docs: http://localhost:8000/docs

### Run Tests (G1)
```bash
pytest -v
```

### Run 100-Rider / 200-Order Simulator (G2)
```bash
# Directly in-process:
python scripts/simulator.py --in-process --riders 100 --orders 200

# Against a running server:
python scripts/simulator.py --url http://localhost:8000 --riders 100 --orders 300
```

### Smoke Check Deployed URL
```bash
python scripts/smoke_check.py --url https://your-deployment.onrender.com
```

### Docker Compose
```bash
docker compose up --build
```
