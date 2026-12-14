# Bolna Call Status Service

A small, production-minded FastAPI + PostgreSQL service that ingests telephony call status webhooks and serves the current authoritative state of any call — even when webhooks arrive **duplicated**, **out of order**, or **concurrently**.

---

## Quick Start (One Command)

```bash
docker compose up --build
```

This starts PostgreSQL 16, runs Alembic database migrations automatically, and launches the FastAPI service at `http://localhost:8000` (interactive Swagger docs at `http://localhost:8000/docs`).

### Local Setup (Without Docker)

Requires Python 3.11+ and a running PostgreSQL instance.

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -e ".[dev]"

cp .env.example .env  # update DATABASE_URL if needed
alembic upgrade head
uvicorn app.main:app --reload
```

---

## API Overview

| Method | Endpoint | Description |
| :--- | :--- | :--- |
| `POST` | `/webhooks/call-status` | Ingest a call status webhook event (idempotent, order-resilient) |
| `GET` | `/calls/{call_id}` | Fetch the current authoritative state of a call (`404` if unknown) |
| `GET` | `/calls/{call_id}/events` | Fetch the chronological audit log of unique events for a call |
| `GET` | `/health` | Health check verifying live PostgreSQL connectivity |

### Example Usage

```bash
# 1. Completed arrives out of order (before in-progress)
curl -s -X POST http://localhost:8000/webhooks/call-status \
  -H "Content-Type: application/json" \
  -d '{
    "event_id": "evt_002",
    "call_id": "call_xyz",
    "status": "completed",
    "timestamp": "2024-01-15T10:30:00Z",
    "metadata": {"duration_sec": 42}
  }' | jq

# 2. Late in-progress arrives — recorded in audit log, does NOT regress state
curl -s -X POST http://localhost:8000/webhooks/call-status \
  -H "Content-Type: application/json" \
  -d '{
    "event_id": "evt_001",
    "call_id": "call_xyz",
    "status": "in-progress",
    "timestamp": "2024-01-15T10:29:18Z",
    "metadata": {"answered": true}
  }' | jq

# 3. Query current state -> still "completed"
curl -s http://localhost:8000/calls/call_xyz | jq

# 4. Inspect full event audit timeline
curl -s http://localhost:8000/calls/call_xyz/events | jq
```

---

## Key Design Decisions

### Data Model

Two PostgreSQL tables updated inside a **single ACID transaction** per webhook:

- **`call_events`** (append-only audit log): Stores every unique event (`event_id TEXT PRIMARY KEY`), its `status_rank`, `event_timestamp`, raw `metadata` (`JSONB`), and an `applied` boolean indicating whether it advanced the call's state or was absorbed as stale.
- **`calls`** (materialized current state): Stores one row per `call_id` (`PRIMARY KEY`) so `GET /calls/{call_id}` is an `O(1)` primary-key lookup rather than a scan/aggregation over events.

### 1. How Duplicates Are Handled

- `call_events.event_id` is the `PRIMARY KEY`.
- Ingestion starts with `INSERT INTO call_events (...) ON CONFLICT (event_id) DO NOTHING RETURNING event_id`.
- If no row is returned, the event was already processed: `calls` is untouched, `event_count` is not incremented, and the endpoint returns **`200 OK`** with `{"duplicate": true, "applied": false, "conflict": false, "current_state": ...}`. If the redelivered content differs from the stored event, `conflict` is `true` (see Known Gaps).
- Returning `200 OK` (rather than `409 Conflict`) follows standard telephony webhook conventions (Twilio, Plivo, Exotel) so providers stop retrying already-processed deliveries.
- Under concurrent duplicate bursts, PostgreSQL serializes conflicting inserts on the `event_id` unique index: exactly one request processes the event and the rest wait until commit, then cleanly return the idempotent duplicate response.

### 2. How Ordering Is Handled

Call lifecycle statuses follow a monotonic rank:

```
initiated (1) → ringing (2) → in-progress (3) → completed (4) / failed (4)
```

Current state is updated via a single atomic PostgreSQL `INSERT INTO calls ... ON CONFLICT (call_id) DO UPDATE` comparing the composite tuple:

```sql
(incoming.status_rank, incoming.event_timestamp, incoming.event_id)
  > (calls.status_rank, calls.last_event_timestamp, calls.last_event_id)
```

- **Status rank first**: A late `in-progress` event can never regress a `completed` call, even if provider servers have minor clock skew.
- **Timestamp + `event_id` tie-breakers**: Equal-rank events (e.g., conflicting terminal states `completed` vs `failed`, or repeated `in-progress` updates) are resolved by newer `event_timestamp`, with `event_id` as a final deterministic tie-breaker.
- **Strict total order (permutation invariance)**: Because `(status_rank, event_timestamp, event_id)` is a strict total order across distinct events, **any** arrival order of the same set of events converges to the exact same final state (`status`, `last_event_id`, `last_event_timestamp`, `metadata`).
- **Concurrency safety**: `INSERT ... ON CONFLICT (call_id) DO UPDATE` acquires a row-level lock on `calls(call_id)` inside PostgreSQL, eliminating read-modify-write race conditions across concurrent requests and multiple API workers.
- **Full auditability**: Stale out-of-order events are still persisted in `call_events` with `applied = false` and visible via `GET /calls/{call_id}/events`.

### 3. One Thing I'd Do Differently With More Time

**Decouple webhook ingestion from synchronous database writes using a durable queue (e.g., Kafka / SQS / Redis Streams) partitioned by `call_id`, paired with provider HMAC signature verification.**

At high call volumes, telephony providers impose strict webhook ack timeouts (often 2–5s) and retry aggressively on slow responses or transient DB hiccups. In production, the HTTP edge should authenticate the provider signature, persist/enqueue the raw event immediately with `202 Accepted`, and let worker consumers apply the idempotent PostgreSQL state machine partitioned by `call_id` — with a dead-letter queue for malformed payloads and transactional outbox events for downstream consumers (billing, analytics, agent orchestration).

---

## Known Gaps & Tradeoffs

- **No webhook authentication / HMAC verification**: Left out to keep local testing frictionless; in production, provider-specific signature verification (e.g., `X-Twilio-Signature`) would sit at the router/middleware layer.
- **Same `event_id` with conflicting payload**: Detected, not silently ignored. Each `call_events` row stores a SHA-256 fingerprint of its canonical payload. A redelivery with the same `event_id` but a different fingerprint returns `200 OK` with `"conflict": true` and logs a warning. The original event is kept and the new payload is discarded. We return `200` rather than `409` because providers retry on non-2xx responses, so a `409` would cause a retry loop. Rows created before migration `0002` have no fingerprint, so they can't be compared and are never flagged.
- **Metadata on `calls` reflects the winning event only**: Keeping `calls.metadata` equal to the winning event's metadata guarantees strict order-independence without re-aggregating. Per-event metadata from earlier stages (e.g., caller info on `initiated`) remains queryable via `GET /calls/{call_id}/events`.
- **Table growth & observability**: `call_events` will grow continuously and should be range-partitioned by `received_at` (with archival/retention policies) at scale, alongside Prometheus/OpenTelemetry metrics for duplicate rates, out-of-order rates, and ingestion latency.

---

## Postman Collection

Import [`postman_collection.json`](./postman_collection.json) into Postman.

- Collection variable `baseUrl` defaults to `http://127.0.0.1:8000`
- Folder **2. Out-of-order demo** walks through completed-first → late in-progress → identical duplicate → conflicting redelivery
- Folder **3. Query call state** fetches current state and the audit timeline
- Built-in Postman tests assert the expected `duplicate` / `applied` / `conflict` flags

---

## Running Tests & Linting

Tests run against a real PostgreSQL database (no mocked DB) and cover:
- Normal in-order lifecycle progression
- Sequential and concurrent (`asyncio.gather`) duplicate deliveries
- Out-of-order delivery (`completed` before `in-progress`) and clock-skew resilience
- Permutation invariance across all `4! = 24` arrival orders of a call lifecycle
- Equal-rank terminal conflicts (`completed` vs `failed`) and deterministic tie-breaking
- Input validation, `404` handling, event audit timeline, and `/health`

```bash
# Point TEST_DATABASE_URL (or DATABASE_URL) to a running PostgreSQL instance
TEST_DATABASE_URL=postgresql+asyncpg://bolna:bolna@localhost:5432/bolna_calls pytest -v

# Lint
ruff check app tests
```
