# webhook-relay

A webhook delivery service: accept an event over HTTP, fan it out to subscriber
URLs, and keep retrying — with exponential backoff, HMAC-signed requests, an
append-only attempt log, and a dead-letter queue you can inspect and replay.

The interesting part is not the CRUD. It is what happens when the subscriber is
down.

- **Live API:** <https://webhook-relay-3zgr.onrender.com> · **Interactive docs:** [`/docs`](https://webhook-relay-3zgr.onrender.com/docs)
- **Health:** <https://webhook-relay-3zgr.onrender.com/health>

> Running on Render's free tier, so the first request after ~15 minutes of
> inactivity wakes the container and takes up to a minute. Hit `/health` first.
> While it sleeps the worker and beat sleep too, which is exactly the case the
> recovery sweep exists for — a delivery scheduled before the shutdown is
> re-enqueued from Postgres within 60 seconds of waking, not lost.

**Try it.** Every protected route needs `X-API-Key`. The hosted demo uses a
deliberately public key:

```
X-API-Key: demo-public-key
```

Paste it into the **Authorize** button on [`/docs`](https://webhook-relay-3zgr.onrender.com/docs)
and you can drive the whole thing from the browser. See
[Why the public demo is not an open relay](#why-the-public-demo-is-not-an-open-relay)
for what that key can and cannot do.

---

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

**Ingest is deliberately fast and dumb.** `POST /events` validates the body,
writes one `event` row plus one `delivery` row per matching subscription,
enqueues one task per delivery, and returns `202 Accepted`. No outbound HTTP
happens on the request thread.

**The worker owns everything that can fail.** It loads the delivery, POSTs to
the subscriber with a signature header, records an attempt row either way, and
either marks the delivery succeeded or schedules the next try. Exhausted
deliveries become `dead` — not deleted — and stay queryable and replayable.

---

## Watch it retry

The service ships its own subscriber so you can see the retry curve without
writing a client. `POST /sink/flaky` returns `503` twice per event, then `200`.

```bash
export KEY=demo-public-key
export API=https://webhook-relay-3zgr.onrender.com

# 1. Subscribe the built-in flaky sink.
curl -s -X POST $API/subscriptions \
  -H "X-API-Key: $KEY" -H "Content-Type: application/json" \
  -d "{\"name\":\"demo\",\"target_url\":\"$API/sink/flaky\",\"event_types\":[\"order.created\"]}"
# -> 201, and the signing secret, shown this once and never again.

# 2. Fire one event.
curl -s -X POST $API/events \
  -H "X-API-Key: $KEY" -H "Content-Type: application/json" \
  -d '{"event_type":"order.created","payload":{"id":1}}'
# -> 202 Accepted, with the delivery ids it just created.

# 3. Wait a few seconds, then read the attempt log.
curl -s $API/deliveries/1 -H "X-API-Key: $KEY"
```

The attempts are the point — note the widening gaps between `attempted_at`:

```json
{
  "id": 1,
  "status": "succeeded",
  "attempt_count": 3,
  "next_attempt_at": null,
  "attempts": [
    {"attempt_number": 1, "status_code": 503, "attempted_at": "...:15.309588Z"},
    {"attempt_number": 2, "status_code": 503, "attempted_at": "...:16.237103Z"},
    {"attempt_number": 3, "status_code": 200, "attempted_at": "...:18.277197Z"}
  ]
}
```

`GET /sink/messages` shows what the subscriber actually received, including the
`X-Signature`, `X-Event-Id`, and `X-Delivery-Id` headers.

**For the dead-letter path**, point a subscription at `/sink/always-fail`
instead. After five attempts the delivery goes `dead` and stops:

```
status: dead, attempt_count: 5, attempts: [500, 500, 500, 500, 500]
```

```bash
curl -s "$API/deliveries?status=dead" -H "X-API-Key: $KEY"
curl -s -X POST $API/deliveries/2/replay -H "X-API-Key: $KEY"   # -> 201, a NEW delivery
```

Replay creates a fresh delivery. The dead one keeps its five attempt rows.

---

## The delivery contract

**At-least-once, never exactly-once.** Duplicates are possible and subscribers
must be idempotent. Every outbound POST carries `X-Event-Id` and
`X-Delivery-Id` so a receiver can deduplicate.

### Retryability

| Response | Outcome |
|---|---|
| `2xx` | succeeded |
| `5xx`, `408`, `429`, timeout, connection error | retry (burns the budget) |
| `429`/`503` with a usable `Retry-After` | retry after that delay instead of the backoff curve |
| other `4xx` (`400`, `401`, `404`, `422`) | **dead immediately** |

Retrying a `422` five times produces five identical failures. The subscriber
has stated the payload is wrong; repeating it is a bug, not resilience.

### Backoff

```
delay = random(0, min(2 ** (attempt - 1), 60))   # 5 attempts
```

Roughly 1 → 2 → 4 → 8 → 16 seconds, so a full lifecycle finishes inside a demo.

### Signing

```
X-Signature: t=<unix>,v1=<hmac_sha256(secret, "<t>.<body>")>
```

Stripe's scheme. The timestamp is inside the signed material, so a captured
request cannot be replayed against the subscriber later. Verify by recomputing
the HMAC and checking the timestamp is recent — with `hmac.compare_digest`,
never `==`.

---

## API surface

Everything except `/health` and `/sink/*` requires `X-API-Key`.

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/subscriptions` | Create; returns the signing secret **once** |
| `GET` | `/subscriptions` | List (never discloses secrets) |
| `PATCH` `DELETE` | `/subscriptions/{id}` | Update / remove |
| `POST` | `/events` | Ingest and fan out, returns `202`; honors `Idempotency-Key` |
| `GET` | `/events/{id}` | The event and its deliveries |
| `GET` | `/deliveries` | Filter by `?status=` and `?subscription_id=` |
| `GET` | `/deliveries/{id}` | Full attempt history |
| `POST` | `/deliveries/{id}/replay` | Clone a dead delivery into a new one |
| `POST` | `/sink`, `/sink/flaky`, `/sink/always-fail` | The built-in demo subscriber |
| `GET` | `/sink/messages` | What the sink received |

Errors use one envelope throughout:

```json
{"error": {"code": "NOT_FOUND", "message": "...", "details": {}}}
```

---

## Design decisions

**The retry policy is a pure function.** `classify()`, `backoff_seconds()`, and
`parse_retry_after()` in `app/services/retry.py` take no session, no clock, and
no network. The worker owns the I/O; this module owns the policy. That is why
the retry semantics can be tested exhaustively without a broker running, and
why the jitter draw is injectable rather than patched onto a global.

Full jitter is load-bearing, not decoration. If a subscriber fails while many
deliveries are in flight, an undithered curve reconverges all of them onto the
same instant at every retry boundary — the subscriber gets hit by a synchronized
herd exactly as it tries to recover.

**Idempotency is arbitrated by the database, not by a lookup.** `Idempotency-Key`
carries a unique constraint. Ingest attempts the insert, catches
`IntegrityError`, and re-selects the original event. A `SELECT`-then-`INSERT`
check has a race window between the two statements that concurrent client
retries will find; the constraint does not.

**Replay preserves history.** `POST /deliveries/{id}/replay` clones the
(event, subscription) pair into a **new** row. Resetting the dead delivery in
place would be cheaper and would erase the record of what went wrong at exactly
the moment someone is trying to understand it.

**Redis is the transport; Postgres is the truth.** Delivery state is durable in
the database, never only in the queue. A `recover_stalled` beat task runs every
60 seconds and does two things: returns `in_flight` rows older than the stall
timeout to `pending` (a worker died mid-delivery), and re-enqueues `pending`
rows whose `next_attempt_at` has already passed (the scheduled task was lost
with the broker). This is what makes a free, ephemeral Redis an acceptable
choice rather than a liability. Re-enqueueing is safe because delivery is
at-least-once by contract — a duplicate task finds the row already terminal and
exits without sending.

### Why the public demo is not an open relay

Publishing an API key for a service whose entire job is "POST this body to that
URL" hands every reader an HTTP proxy running on someone else's account. Point a
subscription at any host on the internet and this service will deliver to it,
five times, with retries, from our IP.

So `ALLOWED_TARGET_ORIGINS` confines it. When set, a subscription's
`target_url` must match one of the listed origins or creation fails with a
`422` — and `PATCH` is validated the same way, so editing a clean subscription
into a dirty one is not a way around it. The hosted demo lists only its own
origin, which means the published key can drive the built-in sink and nothing
else.

The comparison is origin-to-origin, never a substring test. `https://evil.test/https://ours.example`
and `https://ours.example.evil.test` both *contain* the allowed origin and
neither *is* it; `app/services/targets.py` normalizes scheme, host case, and
default ports before comparing, and there are tests for both of those attacks.

An empty allowlist permits everything, which is the right default for local
development and for anyone running this privately. The restriction is
configuration rather than a hardcoded special case — a fork sets its own origin,
and a wrong value fails closed.

**The web app is async; the worker is sync.** Celery tasks are ordinary
synchronous functions, and driving an async SQLAlchemy session from inside one
means an `asyncio.run()` per task: a new event loop, a new connection pool, and
a class of bugs not worth owning. So there are two engines — `asyncpg` for
FastAPI, `psycopg` for the worker — over one database. `Settings.sync_database_url`
derives the second DSN from the first by swapping the driver, so a single
`DATABASE_URL` still configures both processes.

---

## Running it

### Docker Compose (the real topology)

```bash
docker compose up --build
```

Five containers: Postgres, Redis, web, worker, beat. The API is on
`localhost:8000`, docs on `/docs`.

### Locally

```bash
python -m venv .venv && . .venv/Scripts/activate   # or: source .venv/bin/activate
pip install -r requirements-dev.txt
cp .env.example .env

alembic upgrade head
uvicorn app.main:app --reload
celery -A app.celery_app.celery_app worker --loglevel=info   # second terminal
celery -A app.celery_app.celery_app beat   --loglevel=info   # third terminal
```

### Tests

```bash
pytest          # 145 tests, no services required
ruff check . && ruff format --check .
```

The suite runs on **file-backed** SQLite rather than `:memory:`. This project
has two engines over one database, and an in-memory SQLite database is
per-connection — the worker would not see rows the web app wrote. CI
additionally applies the migrations to a real PostgreSQL instance, up → down →
up, so the portable column types (`JSON().with_variant(JSONB, "postgresql")`)
are proven against both.

---

## Deployment compromise

The deployed service runs **web, worker, and beat inside one container**, started
by honcho from the `Procfile`. That is not the right architecture, and it is not
what `docker-compose.yml` describes.

The reason is money: Render's background workers are a paid product, and this
runs on the free tier. Collapsing three processes into one web service is the
only way to get a beat schedule and a Celery worker onto a free plan. The cost
is real — the three processes share one container's CPU and memory, and they
cannot be scaled or restarted independently.

`docker-compose.yml` is the topology the code is actually written for: one
process per container, scaled separately. Nothing in the application knows about
the difference, which is the point — the collapse is a deployment decision, not
a design one.

Two more free-tier notes:

- **The database is Neon, not Render.** Render's free Postgres expires after 30
  days, so `render.yaml` deliberately declares no database; `DATABASE_URL` is set
  in the dashboard.
- **Redis is Render Key Value on the free plan and is ephemeral.** Losing it
  loses queued tasks but not deliveries — the recovery sweep re-enqueues from
  Postgres. This is the design decision above, doing its job.

---

## License

MIT — see [LICENSE](LICENSE).
