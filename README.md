# Tomato Live

Order dispatch and live tracking backend: order API, queue-driven dispatch, rider location ingestion and a Server-Sent Events gateway, in one FastAPI service backed by Postgres and Redis.

Interactive API docs are served at `/docs`.

## What is covered

| Requirement | Code |
|---|---|
| M1 auth, roles, validation, one error format | `app/auth`, `app/security.py`, `app/errors.py` |
| M2 state machine, idempotent order creation | `app/orders` |
| M3 rider locations, offline after 60 s | `app/riders` |
| M4 dispatch with 30 s offers | `app/dispatch`, `app/worker.py` |
| M5 live tracking with ETA | `app/tracking` |
| M6 signed payment webhook | `app/payments` |
| M7 AI support, delay classification | `app/support`, `app/admin` |
| G1 integration tests, G2 simulator | `tests/`, `scripts/simulate.py` |
| Bonus: batching, surge, rate limiting | `app/dispatch/service.py`, `app/ratelimit.py` |

## Architecture

```
  customer / restaurant / rider apps, payment provider
             |  HTTPS                       ^  SSE
             v                              |
  +--------------------- one FastAPI process ---------------------+
  |  Order API, auth, webhook, support         realtime gateway   |
  |  location ingestion          dispatch worker (asyncio tasks)  |
  +-------------+-------------------------------+-----------------+
                v                               v
            Postgres                          Redis
      users, orders, offers,       GEO index and last-seen times
      idempotency, payments        job queue (Streams + delayed ZSET)
      (source of truth)            pub/sub for tracking events
```

Dispatch never runs inside an HTTP request: the request commits to Postgres and enqueues a job. The worker runs inside the API process by default; set `RUN_WORKER=false` and run `python -m app.worker` to split it out.

The queue is compact on Redis Streams (consumer group, crash recovery with `XAUTOCLAIM`, a sorted set for delayed jobs) rather than a library; arq, the obvious choice, is in maintenance-only mode.

## Run it locally

Needs Python 3.13, Postgres and Redis.

```bash
docker run -d --name tomato-pg -p 5432:5432 \
  -e POSTGRES_USER=tomato -e POSTGRES_PASSWORD=tomato -e POSTGRES_DB=tomato postgres:17
docker run -d --name tomato-redis -p 6379:6379 redis:7

python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt
cp .env.example .env
uvicorn app.main:app --reload
```

Tables are created on startup.

## API

Every error has one shape: `{"error": {"code": "...", "message": "...", "details": ...}}`.
Auth is `Authorization: Bearer <JWT>`, from `/api/auth/register`, `/api/auth/login` or `/api/eval/actors`.

| Endpoint | Who | Notes |
|---|---|---|
| `POST /api/auth/register`, `/login`; `GET /api/auth/me` | anyone | customer, restaurant or rider; the admin is seeded from env |
| `POST /api/orders` | customer | `Idempotency-Key` header required |
| `GET /api/orders`, `/api/orders/{id}` | the order's customer, restaurant, rider; admin | `id`, `status`, `total`, `eta`, ... |
| `POST /api/orders/{id}/status` | see the lifecycle below | `{"status": "ACCEPTED"}` |
| `GET /api/orders/{id}/track` | same as the order | SSE stream |
| `POST /api/riders/{id}/location` | that rider | `{"lat", "lng"}`, every 5 s |
| `GET /api/riders/{id}/offers` | that rider | `{"offers": [{"offer_id", "order_id"}]}` |
| `POST /api/riders/{id}/offers/{offerId}/accept`, `/reject` | that rider | |
| `GET /api/riders/{id}`, `/api/riders/{id}/route` | that rider | load; planned stops |
| `GET /api/surge?lat=&lng=` | any signed-in user | demand vs free riders |
| `POST /api/payments/webhook` | payment provider | signed |
| `POST /api/support/ask` | customer | |
| `GET /api/admin/delays`, `/stats`, `/invariants`, `/metrics` | admin | ops |
| `POST /api/eval/actors` | open when `EVAL_HOOKS_ENABLED=true` | test hook |

Order body:

```json
{"restaurant_id": "rst_...", "items": [{"name": "Misal Pav", "quantity": 2, "price": 90}],
 "delivery_location": {"lat": 18.53, "lng": 73.85}}
```

`delivery_location` defaults to the customer's saved location (eval customers have one).

## Order lifecycle

```
PLACED --> ACCEPTED --> READY --> PICKED_UP --> DELIVERED
   \___________\___________\___________\______--> CANCELLED
```

| To | Allowed |
|---|---|
| `ACCEPTED` | restaurant or admin, only after payment succeeded |
| `READY` | restaurant or admin; this queues dispatch |
| `PICKED_UP`, `DELIVERED` | the assigned rider or admin |
| `CANCELLED` | customer from `PLACED`; restaurant from `PLACED` or `ACCEPTED`; admin from any open state |

Anything else is rejected: `409 INVALID_TRANSITION`, or `403` for the wrong role. Each transition locks the order row, so two requests cannot both act on the same state.

**Idempotency:** the key is claimed with a unique `(customer, key)` insert in the same transaction as the order, so parallel retries create one order. A replay returns that order with `Idempotent-Replayed: true`; the same key with a different body is `422`.

## Live tracking

`GET /api/orders/{id}/track` is a Server-Sent Events stream. Send the JWT as a Bearer header, or as `?token=` for a browser `EventSource`.

```bash
curl -N "$BASE/api/orders/$ORDER/track?token=$TOKEN"
```

| Event | Sent when |
|---|---|
| `snapshot` | on connect: status, rider position, ETA |
| `status` | the order changes state |
| `assigned` | a rider accepts |
| `location` | each rider ping: position and a fresh ETA |
| `dispatch` | `offered_to_rider` or `searching_for_rider` |
| `payment` | payment confirmed or failed |
| `rider_offline` | the rider stopped pinging |
| `end` | delivered or cancelled; the stream closes |

**ETA:** straight-line distance x 1.3 road factor at 18 km/h, plus 2 min at each pickup and 1 min at each drop along the rider's planned route. Before a rider is assigned: remaining prep time (15 min by default) + 8 min for a rider + the ride.

## Design questions

### How is double assignment prevented?

The database enforces it, not application memory:

1. `orders.rider_id` is one column, written only while the order row is locked `FOR UPDATE`, with `WHERE rider_id IS NULL`.
2. Unique partial indexes allow at most one `PENDING` and one `ACCEPTED` offer per order.
3. Capacity: a slot is reserved with a conditional `UPDATE` when the offer is made, and a `CHECK (active_load + reserved <= capacity)` constraint backs it.
4. Locks are always taken order first, then rider, so transactions cannot deadlock.

The queue delivers at least once. A dispatch job that runs twice, or twice at the same moment, is harmless because it re-reads state under those locks. `GET /api/admin/invariants` checks the result on live data.

### What happens when a rider accepts after the timeout?

The accept locks the order, then the offer, and compares `expires_at` with the database clock (`clock_timestamp()`), so app server clocks do not matter. A late accept gets `409 OFFER_EXPIRED`, the slot is released and the order moves to the next nearest rider. If the timeout job and the accept arrive together, the row lock serialises them and exactly one wins. A rider who let an offer expire is skipped for that order for 2 minutes; one who rejected it is skipped for good. Retrying a successful accept returns `200` with `already_accepted: true`.

### How do location writes scale?

- A ping uses one atomic Lua operation (`GEOADD`, last-seen time, last position and a monotonic GPS sequence). It does not touch Postgres, except to refill a small tracking cache if Redis has lost it.
- Nearest-rider lookup is `GEOSEARCH` within 5 km; Postgres checks capacity. The spatial shortlist expands from 32 to 200 to the full radius if all shortlisted riders are busy or offline.
- Offline detection is a sorted set of last-ping times. Riders silent for 60 s are removed atomically, and are filtered out at query time even before that sweep runs.
- 10,000 riders pinging every 5 s is 2,000 pings/s, which leaves a single Redis plenty of headroom; the API tier is what you scale first. Next steps: more API instances (tracking already fans out through Redis pub/sub), one geo key per city or zone, Redis Cluster, and location history written asynchronously to a time-series store.

If Redis loses its data, a sweeper rebuilds the work from Postgres: it re-queues `READY` orders with no open offer and expires overdue offers. Riders reappear with their next ping.

## Payments

`X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>`

| Case | Response |
|---|---|
| Missing, malformed or wrong signature, or `t` more than 5 minutes off | `401` |
| The same signed request again | `409 REPLAYED_WEBHOOK` |
| Same event id, freshly signed (a provider retry) | `200` with `duplicate: true`; nothing changes |
| Amount differs from the order total | `422 AMOUNT_MISMATCH` |
| Paid after the order was cancelled | `payment_status: REFUND_REQUIRED` |

```bash
BODY='{"id":"evt_1","type":"payment.succeeded","data":{"order_id":"ord_...","amount":180}}'
T=$(date +%s)
SIG=$(printf '%s.%s' "$T" "$BODY" | openssl dgst -sha256 -hmac whsec_aiopen_r2_test | awk '{print $NF}')
curl -X POST "$BASE/api/payments/webhook" \
  -H "X-Signature: t=$T,v1=$SIG" -H 'Content-Type: application/json' -d "$BODY"
```

## AI support

`POST /api/support/ask` with `{"question": "where is my order?", "order_id": "optional"}`.

- Facts come only from four tools (`list_my_orders`, `get_order`, `get_tracking`, `get_delay_analysis`) that run with the caller's permissions, so one customer can never read another's order.
- Common questions route deterministically. For ambiguous questions with `LLM_API_KEY` set, one bounded OpenAI-compatible model request selects an intent using a forced enum-valued tool call. The model never receives backend order facts and cannot render the customer-facing answer.
- Without a key, or if the model fails or is rejected, rules classify the question. Regardless of intent source, server-owned tools read authorized data and fixed templates render facts. `source` indicates the intent classifier; `status` is always read from the database.
- Delay reasons (kitchen delay, no rider available, rider offline, ...) come from deterministic rules. Customers see them in answers; ops see them aggregated at `GET /api/admin/delays`.

Known questions cost zero model tokens. Ambiguous questions have a 64-output-token limit and a five-second timeout. The LLM cannot invent status, time or delay details in the output because its free text is discarded; delay reasons and ETAs are estimates, not facts about traffic.

## Bonus features

- **Batching:** a same-kitchen insertion is considered only if it saves modeled distance and respects bounded extra delivery delay and promise slack. Up to 12 close candidate riders are considered. The nearest-rider path remains the fallback. `GET /api/riders/{id}/route` shows the optimized shared route.
- **Surge:** when 5 or more orders are waiting and they outnumber the free riders nearby, an order with nobody free within 5 km searches out to 8 km, and batching accepts drops farther apart. Waiting orders are retried oldest first.
- **Rate limits:** token buckets in Redis (`429` with `Retry-After`).

| Bucket | Burst | Sustained |
|---|---|---|
| register, login (per IP) | 20 | 0.5/s |
| create order (per customer) | 100 | 10/s |
| location ping (per rider) | 30 | 5/s |
| support (per user) | 20 | 0.5/s |

## Tests and simulator

```bash
docker exec tomato-pg createdb -U tomato tomato_test
TEST_DATABASE_URL=postgresql://tomato:tomato@localhost:5432/tomato_test \
TEST_REDIS_URL=redis://localhost:6379/15 pytest   # wipes that database

python scripts/simulate.py                        # 200 orders, 100 moving riders
python scripts/simulate.py --orders 300 --duration 120
```

The tests run the real server against real Postgres and Redis, including the dispatch races (parallel accepts, concurrent dispatch jobs, accept against expiry). [GitHub Actions](https://github.com/ashoka0402/Tomato-Live-ai-open/actions) runs the suite and the 300-order/100-rider scenario on main (orders arrive over 120 seconds, with an additional drain window). The simulator drives the public API only and needs `EVAL_HOOKS_ENABLED=true`.

Pre-upgrade baseline reported by the original implementation (not rerun after the hardening changes): 100 riders and 300 orders arriving over 2 minutes, simulator and server on one 2-core machine:

| Run | Delivered | Double assignments | 5xx | `READY` to assigned, p50 / p95 |
|---|---|---|---|---|
| Unrestricted | 300/300 | 0 | 0 | 0.6 s / 1.0 s |
| API process capped at 0.1 CPU, riders polling every 2 s | 300/300 | 0 | 0 | 3.3 s / 6.9 s |

The capped run imitates the CPU of Render's free web service. It did not cap Postgres or Redis, and it is not a measurement on Render.

Riders from an earlier run stay "online" for 60 s after it stops. Start a second run sooner and some offers go to them and time out.

## Deploy to Render

1. Render dashboard: **New > Blueprint**, pick this repository. `render.yaml` creates the web service, Postgres and Key Value in Singapore.
2. When asked for `LLM_API_KEY`, paste a key or leave it empty.
3. Check `https://<your-service>.onrender.com/health` and `/docs`.

Free-tier limits that matter here:

- The web service sleeps after 15 minutes without traffic and takes about a minute to wake. Dispatch timers pause while it sleeps, so point an uptime monitor at `/health` during evaluation.
- The free Postgres database expires 30 days after creation.
- The free Key Value store is memory only. The sweeper described above covers a restart.
- 0.1 CPU is enough for correctness but leaves little headroom. A `0.5c-512mb` instance can be selected in `render.yaml`.

## Research-backed optimization and judge walkthrough

A pragmatic implementation inspired by three research directions, not a claim to reproduce their entire algorithms:

1. **Simoni & Winkenbach (2023), _Crowdsourced on-demand food delivery: An order batching and assignment algorithm_, Transportation Research Part C, 149, 104055.** [DOI](https://doi.org/10.1016/j.trc.2023.104055). Their dynamic insertion/re-optimization approach motivates comparing the incremental cost of a shared route against independent service. Here, a bounded shortlist, positive distance saving, and deadline-aware delay guard keep it cheap.
2. **Joshi et al., _Batching and Matching for Food Delivery in Dynamic Road Networks_ (FoodMatch).** [Paper](https://arxiv.org/abs/2008.12905). The literature motivates reducing the candidate graph before matching. We use Redis GEO shortlist expansion rather than implementing city-wide matching.
3. **Ulmer, Thomas, Campbell & Woyak (2021), _The Restaurant Meal Delivery Problem: Dynamic Pickup and Delivery with Deadlines and Random Ready Times_, Transportation Science 55(1), 75–100.** [Paper](https://ideas.repec.org/a/inm/ortrsc/v55y2021i1p75-100.html). Promise slack and per-order delay constraints protect delivery quality rather than optimizing distance alone.

### Reproducible experiment

```bash
python -m unittest discover -s unit_tests -v
python -m scripts.benchmark_policy --samples 1000 --seed 42
```

The seeded synthetic benchmark compares the former nearest-feasible-stop greedy route with exact feasible sequences for two orders (independent kitchens to exercise diverse routes). Our local run measured 12,673.33 km vs 12,096.60 km **modeled distance**, a **4.55% reduction**, with 431/1,000 cases improved. This is a route-planner experiment, not live courier mileage or a claim of equivalent fleet-wide savings. The real batching policy is more conservative, restricted to same-kitchen candidates and delivery-delay bounds. Run the API simulator separately to measure the actual end-to-end dispatch system.

Admin `GET /api/admin/metrics?minutes=60` reports assignment p50/p95, delivery counts, on-time deliveries, accepted batching offers and *estimated* avoided kilometers. `GET /api/admin/invariants` checks active-load and reservation consistency, unique accepted offers and capacity.

### Reliability and security hardening

- PostgreSQL order versions fence stale Redis tracking writes; Lua changes cache and rider membership together. GPS sequences prevent asynchronous pings from publishing stale coordinates. SSE checks cache versions during heartbeats for missed state updates. An expired signal hides live ETA instead of presenting stale precision.
- Dispatch rechecks candidate freshness and recent rejection/expiry under the order lock before reserving capacity. The partial unique indexes and table capacity constraint remain the final safety authority.
- Production requires non-default secrets. JWT verification pins HS256; body limits, bounded webhook reads, constant-time MAC verification, signature timestamp validation, idempotent event processing and event-ID conflict detection protect request handling. Tracking is limited to authorized participants; pending offers do not grant a tracking stream. API responses use no-store and security headers. The eval-hook actor creation is rate-limited.
- The evaluation deployment must expose the open actor hook and use the **public test webhook key** specified in the brief. Treat that instance as isolated test infrastructure; never use it for real customer/payment data. In production outside evaluation, disable `EVAL_HOOKS_ENABLED`, configure a private webhook secret, restrict CORS and require privileged enrollment of restaurants/riders. Prefer header auth over query-string SSE JWTs, which are supported for compatibility; no access logs on the supplied Render command.
- Cost: no additional services or pay-per-call routing libraries. A ping is one atomic write round trip plus existing rate-limit/fanout work; exact route computation for two orders is bounded at 24 permutations per plan. Common support queries incur no model spend. Redis is still single-node by design; moving multi-key Lua operations to Redis Cluster requires key-slot partitioning.

## Configuration

See `.env.example`. Main settings: `DATABASE_URL`, `REDIS_URL`, `JWT_SECRET`, `PAYMENT_WEBHOOK_SECRET`, `EVAL_HOOKS_ENABLED`, `ADMIN_EMAIL`, `ADMIN_PASSWORD`, `LLM_API_KEY`, `LLM_BASE_URL`, `LLM_MODEL`, `OFFER_TIMEOUT_SECONDS`, `RIDER_OFFLINE_SECONDS`, `DISPATCH_RADIUS_KM`, `BATCHING_ENABLED`, `RATE_LIMIT_ENABLED`.

## Known limitations

- **Prices come from the client.** There is no menu service, so the order total is computed from the item prices (or `total`) in the request. A real deployment must price orders server-side.
- The eval hooks create accounts without authentication. Turn `EVAL_HOOKS_ENABLED` off outside evaluation.
- Distances are straight lines with a road factor; there is no map routing.
- Two-order routes enumerate feasible stop sequences exactly under the modeled distance/time objective. Capacities above two use a bounded greedy fallback. The assignment heuristic is local rather than globally optimal.
- Refunds are flagged (`REFUND_REQUIRED`), not executed.
