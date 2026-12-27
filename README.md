<h1 align="center">Tomato Live — Order Dispatch &amp; Live Tracking Backend</h1>

<p align="center">
  <img src="docs/tomato-live-banner.svg" alt="Tomato Live — Real-Time Order Dispatch &amp; Live Tracking Engine" width="100%" />
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.12%2B-3776AB?style=for-the-badge&logo=python&logoColor=white" alt="Python" />
  <img src="https://img.shields.io/badge/FastAPI-0.115%2B-009688?style=for-the-badge&logo=fastapi&logoColor=white" alt="FastAPI" />
  <img src="https://img.shields.io/badge/SQLite-WAL%20Mode-003B57?style=for-the-badge&logo=sqlite&logoColor=white" alt="SQLite WAL" />
  <img src="https://img.shields.io/badge/Realtime-SSE%20%26%20WebSocket-ff4d4f?style=for-the-badge" alt="SSE and WebSocket" />
  <img src="https://img.shields.io/badge/Auth-JWT%20%2B%20HMAC--SHA256-7c3aed?style=for-the-badge" alt="JWT and HMAC" />
  <img src="https://img.shields.io/badge/Tests-17%2F17%20Passed-22c55e?style=for-the-badge" alt="Tests Passed" />
  <img src="https://img.shields.io/badge/Deployed-Railway-0B0D0E?style=for-the-badge&logo=railway&logoColor=white" alt="Railway" />
</p>

<p align="center">
  <a href="https://tomato-live-api-production-09c031f5.up.railway.app"><strong>Live Control Room</strong></a> ·
  <a href="https://tomato-live-api-production-09c031f5.up.railway.app/docs"><strong>OpenAPI /docs</strong></a> ·
  <a href="https://tomato-live-api-production-09c031f5.up.railway.app/health"><strong>Health Check</strong></a> ·
  <a href="https://tomato-live-api-production-09c031f5.up.railway.app/api/ops/metrics"><strong>Live Metrics</strong></a>
</p>

---

High-concurrency backend designed for **50,000+ orders/day** city-wide food delivery dispatch, real-time GPS tracking with dynamic ETA, cryptographically verified payment webhooks, grounded tool-calling AI support, route batching, surge-aware assignment, and sliding-window rate limiting.

## Live Deployment &amp; Verified Links

| Resource | URL |
| --- | --- |
| **Base API URL** | https://tomato-live-api-production-09c031f5.up.railway.app |
| **Interactive Control Room** | https://tomato-live-api-production-09c031f5.up.railway.app/ |
| **OpenAPI Swagger Docs** | https://tomato-live-api-production-09c031f5.up.railway.app/docs |
| **ReDoc Documentation** | https://tomato-live-api-production-09c031f5.up.railway.app/redoc |
| **Live Telemetry &amp; Invariants** | https://tomato-live-api-production-09c031f5.up.railway.app/api/ops/metrics |
| **Health Probe** | https://tomato-live-api-production-09c031f5.up.railway.app/health |

> **Submission config on Railway**: `ENABLE_EVAL_HOOKS=true`, `WEBHOOK_SECRET=whsec_aiopen_r2_test`, `DEMO_DASHBOARD_ENABLED=true`, `DISPATCH_WORKERS=4`, `OFFER_TIMEOUT_SECONDS=30`, `RIDER_OFFLINE_SECONDS=60`.

---

## Verified Benchmark Results

| Check | Result |
| --- | --- |
| **Integration test suite (`pytest -v`)** | **17 / 17 passed in 4.74s** (zero warnings) |
| **100-rider / 300-order simulator** | **300 / 300 delivered in 10.39s** (target: 2 minutes) |
| **Double assignments (DB-verified)** | **0** (`PASS`) |
| **Capacity violations (DB-verified)** | **0** (`PASS`) |
| **Dispatch latency** | **P50 = 1.03 ms** · **P95 = 2.59 ms** · **P99 = 53.16 ms** |
| **Location ingest latency** | **P50 = 0.01 ms** · **P95 = 0.03 ms** (`1,522` pings) |
| **Live Railway smoke check** | **PASSED** (`ord_903b1cbda07d` → paid → dispatched → AI-verified) |

---

## Architecture

```mermaid
flowchart LR
    C["Customer / Restaurant / Rider"] --> RL["Rate Limiter and Auth Middleware"]
    PG["Payment Provider"] -->|"HMAC-SHA256 Webhook"| API["FastAPI Order and Rider API"]
    RL --> API

    API -->|"Idempotent CAS writes"| DB[("SQLite WAL + Partial UNIQUE Index")]
    API -->|"O(1) cell update"| GEO["Spatial Grid Location Store"]
    GEO -->|"1s batched flush"| DB
    API -->|"Enqueue READY job"| Q["Async Dispatch Queue"]

    Q --> W1["Dispatch Worker Pool"]
    W1 -->|"Nearest + Batch + Surge Score"| GEO
    W1 -->|"Atomic offer write"| DB
    SW["30s Timeout Sweeper"] -->|"Expire + Cascade"| DB
    SW --> Q

    API --> HUB["Realtime Pub/Sub Hub"]
    W1 --> HUB
    HUB -->|"SSE / WebSocket"| TRACK["Live Tracking + Dynamic ETA"]
    API --> AI["Grounded Tool-Calling AI Support"]
    AI --> DB
    AI --> GEO
```

### Core Guarantees (Walkthrough Answers)

#### 1. How do we prevent double assignment under parallel dispatch?
Three independent defense layers enforce the invariant:
1. **Async Queue Isolation**: `POST /api/orders/{id}/status` (`READY`) never dispatches inside the HTTP request. It commits the state transition and pushes a job to `asyncio.Queue` drained by 4 dedicated async worker tasks.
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
- Production horizontal scaling swaps the same `LocationStore` interface to **Redis `GEOADD` / `GEOSEARCH`** via `REDIS_URL`.
- Silent riders (`> 60s` since last ping) are automatically evicted from the dispatchable spatial index by the offline reaper and reflected immediately on reads.

---

## Requirements Matrix

| Area | Implementation |
| --- | --- |
| **M1 Auth &amp; Roles** | HS256 JWT (`customer`, `restaurant`, `rider`, `admin`), strict Pydantic v2 validation, unified error envelope `{error: {code, message, details, request_id}}` |
| **M2 State Machine &amp; Idempotency** | `PLACED → ACCEPTED → READY → PICKED_UP → DELIVERED` (+ cancellation rules), CAS updates, `order_events` audit log, `Idempotency-Key` with SHA-256 request hash check |
| **M3 Rider Locations** | O(1) spatial grid index + batched 1s write-behind flush, exact Haversine nearest search, 60s offline detection reaper |
| **M4 Dispatch** | Async queue + 4 workers, 30s offer timeout + cascading reassignment + radius expansion, 3-layer zero double-assignment &amp; capacity guarantee |
| **M5 Live Tracking &amp; ETA** | SSE (`GET /api/orders/{id}/track`) + WebSocket (`WS /ws/orders/{id}`), leg-aware ETA with road factor (`1.28x`), EMA rider speed, and surge traffic adjustment |
| **M6 Payments** | Raw-body HMAC-SHA256 `X-Signature: t=...,v1=...` check (constant-time), ±300s replay window, idempotent `processed_webhooks`, amount validation, payment gate before `ACCEPTED` |
| **M7 AI Support** | `POST /api/support/ask` with real tool calls (`get_order_snapshot`, `get_order_timeline`, `get_dispatch_attempts`, `get_rider_live_location`, `get_zone_surge_status`, `classify_delay_reason`), optional Gemini layer with status-grounding verifier, ops triage at `GET /api/ops/delays` |
| **Bonus: Route Batching** | Automatically pairs 2 compatible orders (pickup ≤ 1.8km, detour ≤ 3.0km) onto 1 rider route with shared `batch_id` |
| **Bonus: Surge Assignment** | Live 2km zone demand/supply heatmap (`GET /api/ops/surge`) boosting dispatch priority &amp; ETA traffic factor |
| **Bonus: Rate Limiting** | Sliding-window middleware with `X-RateLimit-*` &amp; `Retry-After` headers and consistent `429 RATE_LIMITED` JSON |
| **G1 Tests** | Full async pytest integration suite including parallel accept races, capacity races, timeout cascades, webhook attacks, SSE tracking, AI grounding, batching, surge, and rate limits |
| **G2 Simulator** | `scripts/simulator.py` — 100 moving riders + 200–300 concurrent orders with full invariant report |

---

## Required API Contract &amp; Test Hooks

| Method &amp; Path | Purpose |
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
| `POST /api/support/ask` | Grounded tool-calling AI support &amp; delay classifier |
| `GET /api/ops/metrics` | Live latency percentiles, batch rate, and DB invariant checks (`duplicate_assignments_in_db: 0`) |
| `GET /api/ops/surge` | Live surge zone multipliers |
| `GET /api/ops/delays` | Aggregated ops delay triage |
| `GET /api/ops/batches` | Active batched routes |
| `GET /docs` | Interactive OpenAPI Swagger UI |

---

## Project Structure

```text
TomatoLive/
├── app/
│   ├── main.py              # FastAPI app, lifespan loops, middleware, dashboard mount
│   ├── config.py            # Typed environment settings
│   ├── db.py                # SQLite WAL + BEGIN IMMEDIATE + partial UNIQUE index
│   ├── auth.py              # HS256 JWT + RBAC dependencies
│   ├── errors.py            # Unified error envelope & exception handlers
│   ├── models.py            # Pydantic v2 schemas & validation
│   ├── geo.py               # Haversine, bearing, grid cells & batch detour math
│   ├── location_store.py    # O(1) spatial grid + 1s write-behind flush + 60s reaper
│   ├── surge.py             # Live 2km zone surge tracker
│   ├── eta.py               # Leg-aware dynamic ETA engine
│   ├── state_machine.py     # Legal transitions, CAS updates & payment gate
│   ├── payments.py          # HMAC-SHA256 verifier, replay guard & idempotency
│   ├── dispatch.py          # Async queue, worker pool, batching & 30s sweeper
│   ├── realtime.py          # Pub/Sub hub for SSE & WebSocket tracking
│   ├── support_ai.py        # Grounded tool-calling AI support + delay classifier
│   ├── rate_limit.py        # Sliding-window rate limiter middleware
│   ├── metrics.py           # Thread-safe telemetry & percentile tracker
│   ├── routers/             # REST, SSE, WS, ops & eval route modules
│   └── static/index.html    # Live dark-mode Control Room Dashboard
├── docs/
│   └── tomato-live-banner.svg
├── scripts/
│   ├── simulator.py         # 100-rider / 300-order concurrency simulator (G2)
│   └── smoke_check.py       # Live deployment eval-contract smoke test
├── tests/                   # 17 async integration & race-condition tests (G1)
├── Dockerfile
├── docker-compose.yml
├── render.yaml
├── Procfile
└── requirements.txt
```

---

## Quick Start &amp; Testing

### Local Setup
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

### Run Integration &amp; Race Tests (G1)
```bash
pytest -v
```

### Run 100-Rider / 300-Order Simulator (G2)
```bash
# Directly in-process:
python scripts/simulator.py --in-process --riders 100 --orders 300

# Against the live Railway deployment:
python scripts/simulator.py --url https://tomato-live-api-production-09c031f5.up.railway.app --riders 100 --orders 300
```

### Smoke Check Live Railway URL
```bash
python scripts/smoke_check.py --url https://tomato-live-api-production-09c031f5.up.railway.app
```

### Docker Compose
```bash
docker compose up --build
```

---

## Test Logins &amp; Eval Actors

Automated graders and reviewers can mint fresh JWT tokens for every role in one call (enabled via `ENABLE_EVAL_HOOKS=true`):

```bash
curl -X POST https://tomato-live-api-production-09c031f5.up.railway.app/api/eval/actors \
  -H "Content-Type: application/json" \
  -d '{"riders": 3, "restaurants": 1, "customers": 2, "near": {"lat": 12.9716, "lng": 77.5946}, "rider_capacity": 2}'
```

Or register any role manually via `POST /api/auth/register` (`customer`, `restaurant`, `rider`, `admin`). See [`.env.example`](.env.example) for all configuration variables (no secrets are committed to git; `WEBHOOK_SECRET=whsec_aiopen_r2_test` is the test secret specified in the brief).

## Feature Status

| Requirement | Status |
| --- | --- |
| M1 Auth, roles, validation &amp; consistent errors | Complete &amp; live-verified |
| M2 Order state machine &amp; idempotent creation | Complete &amp; live-verified |
| M3 High-frequency spatial location store &amp; 60s offline detection | Complete &amp; live-verified |
| M4 Async queue dispatch, 30s timeout cascade, zero double-assign | Complete &amp; live-verified |
| M5 Live SSE + WebSocket tracking &amp; dynamic ETA | Complete &amp; live-verified |
| M6 HMAC-SHA256 payment webhook, replay guard &amp; payment gate | Complete &amp; live-verified |
| M7 Grounded tool-calling AI support &amp; ops delay classification | Complete &amp; live-verified |
| G1 Dispatch race integration tests (17 tests) | Passing (`4.74s`) |
| G2 100-rider / 300-order simulator | Passing (`10.39s`, 0 conflicts) |
| Bonus: Route batching (2 orders on 1 route) | Complete &amp; tested |
| Bonus: Surge-aware zone assignment &amp; heatmap | Complete &amp; tested |
| Bonus: Sliding-window rate limiting (`429` + headers) | Complete &amp; tested |

See [`ARCHITECTURE.md`](ARCHITECTURE.md) for system diagrams, relational data model, concurrency proof, scaling math, and trade-offs.

## AI Usage Log

- Used an AI coding assistant (Antigravity / Gemini) to accelerate scaffolding FastAPI modules, writing the pytest race-condition test suite, creating the SVG README banner, and deploying to Railway.
- Reviewed and verified all critical invariants manually and automatically: `BEGIN IMMEDIATE` multi-predicate locking, partial `UNIQUE` indexes, raw-body HMAC verification with constant-time compare, replay window enforcement, grounded AI tool traces, `17/17` integration tests, `100-rider / 300-order` load simulator, and a 10-point live Railway verification.

