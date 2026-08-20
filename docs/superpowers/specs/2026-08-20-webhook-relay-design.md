# webhook-relay — Design

**Date:** 2026-08-20
**Status:** approved (brainstorming complete, pending implementation plan)
**Repo:** `C:\Users\Luvas\Documents\Curriculum\webhook-relay` → to be published at `github.com/Thequing/webhook-relay`

## Purpose

A reliable webhook delivery service: accept an event over HTTP, persist it, and deliver it to subscriber URLs from a background worker with exponential backoff, a full attempt audit trail, and an inspectable dead-letter queue.

This is the second proof-of-competence project for the backend Python job search. It exists to close one specific gap that `clinic-scheduler-api` does not cover: **queues and asynchronous job processing** (Celery, Redis, retries, idempotency, delivery semantics), which is the capability most frequently named in the backend job ads being targeted.

Deliberate contrasts with `clinic-scheduler-api`, so the two projects read as breadth rather than repetition:

| | clinic-scheduler-api | webhook-relay |
|---|---|---|
| Shape | request/response CRUD + domain rules | asynchronous job processing |
| Auth | JWT, human users, roles | API key, machine-to-machine |
| Hard part | scheduling constraints | delivery semantics under failure |
| Failure model | reject invalid input | tolerate an unreliable network |

## Success criteria

1. A recruiter opening `/docs` can fire an event at a deliberately flaky subscriber and watch the attempt log fill in with widening timestamps, without reading any code.
2. An interviewer asking "what happens when the worker dies mid-delivery?" gets a concrete, implemented answer.
3. CI is green: lint, tests, migration round-trip on real Postgres, Docker build.
4. Live and reachable on a free tier, linked from LinkedIn.
5. Built inside one weekend (~15h).

## Non-goals (YAGNI)

Explicitly out of scope, to be defended as absent rather than half-built: multi-tenancy; per-subscription rate limiting; per-event-type payload schemas; a web dashboard; subscriber authentication beyond the shared HMAC secret; exactly-once delivery (see Delivery contract).

## Architecture

Four processes, two deployables.

```
                    ┌─────────────────────────────┐
  POST /events ───▶ │  FastAPI (web)              │
  X-API-Key         │  ingest · subscriptions     │
  Idempotency-Key   │  delivery inspection · sink │
                    └──────┬───────────────┬──────┘
                           │ persist       │ enqueue
                           ▼               ▼
                    ┌────────────┐   ┌───────────┐
                    │ Postgres   │   │  Redis    │
                    │  (Neon)    │   │ (broker)  │
                    └────────────┘   └─────┬─────┘
                           ▲               │ consume
                           │ record        ▼
                           │        ┌──────────────┐
                           └────────│ Celery worker│───▶ subscriber URL
                                    │  deliver()   │      (HMAC-signed POST)
                                    └──────────────┘
```

**Ingest is deliberately fast and dumb.** `POST /events` validates the body, writes one `event` row plus one `delivery` row per matching active subscription, enqueues one task per delivery, and returns `202 Accepted` with the event id. No outbound HTTP occurs on the request thread.

**The worker owns everything that can fail.** It loads the delivery, POSTs to the subscriber with an HMAC signature header, records an attempt row either way, and either marks the delivery succeeded or schedules a retry. Exhausted deliveries become `dead` — not deleted — and remain queryable and replayable.

**The web app is async; the worker is sync.** Celery tasks are synchronous functions, and driving an async SQLAlchemy session from inside one means an `asyncio.run()` per task — a new event loop, a new connection pool, and a class of bugs that is not worth owning on a weekend. So there are two engines: `asyncpg` for FastAPI, `psycopg` for the worker, over the same database. `Settings.sync_database_url` derives the second DSN from the first by swapping the driver, so only one environment variable is ever configured. This is a normal split in production Celery deployments and it is a better interview answer than a hand-rolled loop.

**Redis is the transport; Postgres is the truth.** Durable delivery state lives in the database, not in the queue. If the broker is wiped, `pending` rows survive and the reaper re-queues them. This also makes Render's ephemeral free Redis an acceptable choice.

**The demo sink is part of the product, not a test fixture.** `POST /sink` records what it receives; `POST /sink/flaky` fails a configurable number of times before succeeding; `POST /sink/always-fail` never succeeds. This is what makes criterion 1 achievable.

## Data model

### `subscription`

`id` · `name` · `target_url` · `secret` (HMAC key, generated on create, returned exactly once) · `event_types` (`text[]`, `{"*"}` matches all) · `is_active` · `created_at`

### `event`

`id` (uuid) · `event_type` · `payload` (JSONB) · `idempotency_key` (nullable, **unique**) · `received_at`

Written once, never mutated. Keeps the ingest transaction short.

### `delivery` — the unit of work, one row per (event × subscription)

`id` · `event_id` FK · `subscription_id` FK · `status` · `attempt_count` · `next_attempt_at` (nullable) · `created_at` · `completed_at` (nullable)

```
pending ──▶ in_flight ──┬──▶ succeeded        (2xx)
   ▲                    │
   └── retry scheduled ─┴──▶ dead             (budget exhausted, or non-retryable 4xx)
```

### `delivery_attempt` — append-only audit trail

`id` · `delivery_id` FK · `attempt_number` · `status_code` (nullable) · `error` (nullable) · `duration_ms` · `attempted_at`

`GET /deliveries/{id}` returns the delivery with its full attempt history, so failure is inspectable rather than a log line.

### `sink_message` — demo only, documented as such

`id` · `headers` (JSONB) · `body` (JSONB) · `received_at`

### Indexes worth having opinions about

- `delivery (status, next_attempt_at)`, partial `WHERE status = 'pending'` — the retry sweep never scans completed work.
- `delivery_attempt (delivery_id, attempt_number)` unique — a double-recorded attempt becomes a database error rather than a silent data bug.

## Delivery contract and retry semantics

**At-least-once, not exactly-once.** Duplicates are possible; subscribers must be idempotent. Every outbound POST carries `X-Event-Id` and `X-Delivery-Id` so receivers can deduplicate.

### Retryability

| Response | Outcome |
|---|---|
| `2xx` | succeeded |
| `5xx`, `408`, `429`, timeout, connection error | retry (burns budget) |
| `429`/`503` with a usable `Retry-After` | retry after that delay instead of the backoff curve |
| other `4xx` (`400`, `401`, `404`, `422`) | **dead immediately** |

Retrying a `422` five times produces five identical failures. The subscriber has stated the payload is wrong; repeating it is a bug, not resilience.

### Backoff

`delay = random(0, min(2 ** (attempt - 1), 60))` seconds, budget of 5 attempts — roughly 1 → 2 → 4 → 8 → 16s, so a full retry lifecycle completes inside a `/docs` demo.

Full jitter is load-bearing, not decoration: if a subscriber fails while many deliveries are in flight, undithered backoff reconverges them into synchronized thundering herds at every retry boundary.

Implemented as a **pure function** so it is testable without a clock.

`Retry-After` is honored only when it parses as delta-seconds and falls in `1..60`; anything absent, malformed, or larger falls back to the backoff curve. An unbounded `Retry-After` is a subscriber-controlled input, and letting a remote server pin a worker slot for an arbitrary duration is a denial-of-service vector rather than politeness. The clamp is one line and it is worth being able to explain.

### Inbound idempotency

`Idempotency-Key` carries a unique constraint. The handler attempts the insert and catches `IntegrityError`, then re-selects and returns the original event id. A `SELECT`-then-`INSERT` check has a race window between the two statements that concurrent client retries will find; the constraint is the arbiter.

### Signing

`X-Signature: t=<unix>,v1=<hmac_sha256(secret, "<t>.<body>")>` (Stripe-style). Signing the timestamp alongside the body prevents a captured request from being replayed against the subscriber later. Verify with `hmac.compare_digest`, never `==`.

### Worker crash recovery

A killed worker would otherwise strand a delivery in `in_flight` forever. Two defenses:

- Celery runs with `acks_late=True` and `reject_on_worker_lost=True`, so the broker redelivers.
- A **`recover_stalled` beat task**, running every 60s, does two things:
  1. returns `in_flight` rows older than 5 minutes to `pending` (worker died mid-delivery);
  2. re-enqueues `pending` rows whose `next_attempt_at` has already passed (the scheduled Celery task was lost — e.g. the ephemeral free Redis was wiped).

The second job is what the partial index on `delivery (status, next_attempt_at) WHERE status = 'pending'` serves, and it is what makes "Redis is the transport, Postgres is the truth" true in practice rather than only in principle. Re-enqueueing is safe because delivery is at-least-once by contract; a duplicate task finds the row already `in_flight` or `succeeded` and exits without sending.

### Replay

`POST /deliveries/{id}/replay` clones the (event, subscription) pair into a **new** delivery row. The dead delivery and its attempt history stay intact — recovering from an incident must not destroy the evidence of it.

## API surface

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/events` | ingest; `202` + event id; honors `Idempotency-Key` |
| `GET` | `/events/{id}` | event with its deliveries |
| `POST` | `/subscriptions` | create; returns `secret` once |
| `GET` | `/subscriptions` | list |
| `PATCH` | `/subscriptions/{id}` | activate/deactivate, edit target |
| `DELETE` | `/subscriptions/{id}` | remove |
| `GET` | `/deliveries` | filter by `status`, `subscription_id`; paged |
| `GET` | `/deliveries/{id}` | delivery + full attempt history |
| `POST` | `/deliveries/{id}/replay` | clone into a new delivery |
| `POST` | `/sink`, `/sink/flaky`, `/sink/always-fail` | demo subscriber endpoints |
| `GET` | `/sink/messages` | what the sink received |
| `GET` | `/health` | liveness |

`/sink/flaky` takes `?fail_times=N` (default 2) and counts failures **keyed by the inbound `X-Event-Id` header**, not per request and not per delivery. Keying on the event is what makes the counter survive across retries of the same delivery, so the endpoint returns `503` for the first N attempts and `200` afterwards — which is precisely the "watch it fail twice, then succeed" demo. The counter lives in a `sink_message`-adjacent table rather than in process memory, because the web process may be restarted by the free tier between attempts.

Auth is `X-API-Key` on all non-sink, non-health routes. Machine-to-machine service, so an API key is the correct idiom; it also avoids re-demonstrating the JWT work already shown in `clinic-scheduler-api`.

Errors use a consistent JSON envelope, following the `app/errors.py` pattern from the clinic repo.

## Testing strategy

**Pure logic, no I/O.** The backoff calculator and the retryability classifier are plain functions: assert the delay stays within `[0, min(2 ** (n - 1), 60)]`, assert the cap holds at high attempt numbers, and drive the status-code table above as a parametrized test.

**API surface.** `httpx.AsyncClient` against the app on **file-backed SQLite**, reusing the `tests/conftest.py` fixture pattern from the clinic repo. Ingest returns `202` and creates one delivery per matching subscription; a repeated `Idempotency-Key` returns the same event id and creates no second delivery; inspection endpoints filter and page correctly.

Two consequences of testing on SQLite, both deliberate:

- **Column types must be portable.** Use SQLAlchemy's generic `JSON` with `.with_variant(JSONB, "postgresql")` rather than raw `JSONB`, and store `event_types` as a JSON array rather than `text[]`. Postgres still gets JSONB in production; the suite still runs with no services. Partial indexes work on both engines, so the `WHERE status = 'pending'` index is unaffected.
- **The database must be a file, not `:memory:`.** The clinic repo uses in-memory SQLite, but this project has two engines (see below) and an in-memory database is per-connection — the sync worker engine would not see the async web engine's rows. A temp file makes both engines share one database, at negligible cost.

**Worker.** Celery in `task_always_eager` mode, outbound HTTP stubbed with `respx`:

- `200` → succeeded, exactly one attempt row
- `500` → `attempt_count` incremented, retry scheduled
- `422` → straight to `dead`, budget not burned
- budget exhaustion → `dead` with five attempt rows
- reaper: a stale `in_flight` row returns to `pending`

**End-to-end.** One test: fire an event at a subscription pointed at `/sink`, assert a `sink_message` row exists.

**Migrations.** Carry over the `alembic upgrade head` / `downgrade base` round-trip test from the clinic repo — it already caught a real bug there.

Target: ~45–55 tests.

## CI

A near-copy of the `clinic-scheduler-api` workflow (reuse is worth an hour of the budget, and a consistent house style reads well to a reviewer): ruff lint + format check; pytest against Postgres **and** Redis service containers; the migration round-trip; a Docker build.

## Deployment

- **Postgres:** new free Neon project.
- **Redis:** Render Key Value, free instance (25 MB, ephemeral — acceptable per "Redis is the transport, Postgres is the truth").
- **App:** a single free Render web service running uvicorn, the Celery worker, and beat together under a `Procfile` via honcho.
- `render.yaml` declares **no** database (the lesson from `clinic-scheduler-api`: Render's free Postgres expires after 30 days).
- `docker-compose.yml` shows the correct topology with separate services.

**The compromise is documented, not hidden.** The README states plainly that processes are colocated because Render's background workers are a paid product, and describes what would change on a real deployment. Presented that way it reads as judgment rather than as a shortcut.

**Credential handling:** generate the Neon connection string directly into Render's environment. Do not paste it into a chat transcript.

## Budget

| Phase | Hours |
|---|---|
| Scaffold + CI (adapted from clinic repo) | 2.0 |
| Models + migrations | 1.5 |
| Ingest + subscriptions API | 2.0 |
| Worker + retry + signing | 3.5 |
| Sink + replay + reaper | 1.5 |
| Tests | 2.5 |
| Deploy + README | 2.0 |
| **Total** | **≈15.0** |

This is the top of a weekend, not the middle. If Saturday runs long, the cut line is the **reaper** first and **`Retry-After` handling** second. Both are additive; neither breaks the demo or the core story.

## LinkedIn follow-through

The project ships with a PT-BR post angle already chosen — the strongest candidate is why a `422` must not be retried, or why jitter belongs in backoff. Both are short, concrete, and readable by non-specialists. Add a `Projetos` entry and a Featured link card as was done for `clinic-scheduler-api`, and attribute Celery and Redis as skills to this project.
