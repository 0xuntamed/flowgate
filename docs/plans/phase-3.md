# Phase 3 plan — Quotas and scheduler core

**Status:** approved 2026-10-23, with the recommended answers to P3-Q1 to P3-Q7 · against spec v1.1
Items marked **(+)** go beyond the Phase 3 build list (approved with the plan). Tests come first for `limiter` and `sched` (spec 16.1).

---

## 1. Scope

From spec section 15, Phase 3 builds:

- `internal/limiter`: the token bucket, with reserve, settle and retry-after.
- `internal/sched`: per-tenant queues, weighted DRR, priority classes, aging, concurrency limits and the queue timeout.
- The event loop that connects them to the edge.
- `429` and `503` responses with reason codes.

| Covered | Partly covered | Not in Phase 3 |
|---|---|---|
| FR-TOK-02 to 04; FR-QUO-01 to 03, 06 to 09; FR-SCH-01 to 10, 12; INV-1 to 7, INV-8 (reservations settle to the ledger's tokens) | FR-QUO-04 (daily cap, P3-Q5), FR-QUO-05 (policy changes through the 2 s directory reload; versioned snapshots come in Phase 4), FR-SCH-01 and 04 (one pool, the static backend) | Pressure and shedding (FR-HLT, `pressure_shed`), retry placement (FR-SCH-11, P3-Q7), routing and pools (FR-RTE), replay (FR-TRC) |

**Request states that become reachable:**

- `Queued`: a request waits in its tenant's queue.
- `Rejected_Quota`: 429.
- `Rejected_Capacity` with `queue_full`: 503.
- `Shed` with `queue_timeout`: 503.

---

## 2. Request path

The `admission` loop below wraps `sched.State`, which owns the buckets.

```mermaid
sequenceDiagram
    autonumber
    participant E as Edge (request goroutine)
    participant L as admission loop (one goroutine)
    participant S as sched.State (pure)
    participant B as Backend

    E->>E: auth, alias, prompt estimate
    E->>E: reservation = prompt_est + effective_max_tokens (FR-TOK-02)
    E->>L: Admit(request) — waits
    L->>S: Step(Submit, now)
    alt over quota or too large
        S-->>L: Reject 429
        L-->>E: 429 + Retry-After
    else queue full
        S-->>L: Reject 503 queue_full (reservation released)
    else queued
        Note over S: waits in the (tenant, pool) queue; DRR picks it
        S-->>L: Dispatch (queue wait)
        L-->>E: dispatched
        E->>B: proxy (Phase 1 and 2 path)
        E->>L: Done(actual tokens), same numbers as the ledger row
        L->>S: Step(Done): settle, free the slot, dispatch the next
    end
    Note over E,L: Client leaves while queued → Cancel → removed, reservation refunded.<br/>Waited past queue_timeout → Shed 503 queue_timeout, reservation refunded.
```

---

## 3. Files

```
migrations/00003_quota_policy.sql         quota_policy table (section 5)
internal/
  limiter/
    bucket.go       token bucket in fixed-point integers, reserve, settle, retry-after (PURE)
    daily.go        daily token cap per UTC day (PURE)
  sched/
    state.go        State, Config, Step(event, now) → actions (PURE)
    events.go       Submit, Done, Cancel, Tick, Configure; actions Dispatch, Reject, Shed
    drr.go          per-pool weighted DRR with arithmetic top-up, priority classes, aging
    fifo.go         the fifo policy (section 9.5)
  admission/  (+)   the one goroutine that owns sched.State: events in through a bounded channel,
                    a timer for timeouts and aging, metrics (P3-Q2)
  tenant/           QuotaPolicy in the directory snapshot; store reads and writes it
  admin/            GET and PUT /admin/v1/tenants/{id}/quota
  edge/             reservation, Admit, 429 and 503 mapping, Done and settle, real queue wait
cmd/flowgate/       wires the admission loop; scheduler settings (P3-Q4)
docs/decisions/0006-limiter-and-scheduler.md
```

---

## 4. Design

### 4.1 One state machine (P3-Q1)

`sched.State` owns every per-tenant bucket (a `limiter.Bucket` value) along with the queues and counters. One `Step` therefore handles a whole admission:

- the too-large check;
- the daily cap;
- the bucket;
- the queue depth;
- enqueueing;
- dispatching.

`Done` settles and frees the slot in the same step. There are no locks, the order of events alone decides every outcome (INV-7), and Phase 5 replay drives exactly this code (FR-SCH-10).

### 4.2 Token bucket (`internal/limiter`, pure)

- **Fixed-point integers.** The level is kept in units of 1/60,000 of a token, so a refill of `tokens_per_minute` tokens per minute is exactly `tokens_per_minute` units per millisecond. Every result is an exact integer, so replay hashes never depend on the CPU.
- **Spec 8 formulas,** in those units:
  - **Refill:** `level = min(capacity, level + tpm × Δms)`, with an overflow guard after a long idle.
  - **Reserve:** succeeds if `level ≥ r`.
  - **Too large:** if `r > capacity`, a permanent `request_exceeds_quota_capacity` with no `Retry-After` (FR-QUO-08).
  - **Retry-After:** `⌈(r − level) ÷ tpm⌉` ms, rounded up to whole seconds for the header.
  - **Settle:** `level += reserved − actual`, capped at capacity. The level may go negative (debt).
- **Settle reports `refund` and `extra`,** so INV-1 can be checked: `reserved − refund + extra = actual`.
- **Unlimited policy** (null `tokens_per_minute` and `burst_tokens`, FR-QUO-09): every reservation passes, and nothing is tracked.
- **Policy change** (FR-QUO-05): the level is kept and clamped to the new capacity. A new bucket starts full.
- **Time:** milliseconds, from the event only (FR-QUO-06). An earlier `now` counts as the last one.

### 4.3 Daily cap (FR-QUO-04, P3-Q5)

- **The day** is the UTC day of the event time. A reservation counts toward it at once, settle corrects it to the actual tokens, and it resets at UTC midnight.
- **At the cap:** 429 `daily_quota_exceeded`, with `Retry-After` set to midnight.
- **On startup** the loop seeds each tenant's usage for today from the ledger (`SUM(prompt + completion)` since UTC midnight), so a restart cannot reset the cap.

### 4.4 Reservation (FR-TOK-02 to 04, P3-Q3)

- **Formula:** `reservation = prompt_estimate + effective_max_tokens`.
- **`effective_max_tokens`:** the request's `max_completion_tokens` or `max_tokens`, or the tenant's `default_max_tokens` if it sets neither. It is capped at the tenant's `max_tokens_limit` when one is set.
- **The body is not changed** (FR-EDG-13). A completion longer than the reservation settles as debt (FR-TOK-03).
- **Settlement** uses the same token numbers as the request's ledger row (Phase 2's rules: backend usage, an estimate, or 0). That makes settled tokens equal ledger tokens (INV-8) by construction.
- **Cancelled or failed requests** settle with what they used, possibly 0 (FR-TOK-04).

### 4.5 Scheduler (`internal/sched`, pure)

- **Events** carry the request ID, tenant, pool and reservation:
  - `Submit`;
  - `Done(actual)`, for a running request;
  - `Cancel`, when the client leaves while queued;
  - `Tick`, which only moves time;
  - `Configure`, with the tenants' weights, classes and quota policies plus the scheduler settings.
- **Actions:**
  - `Dispatch(queue_wait)`;
  - `Reject(status, code, retry_after, permanent)`;
  - `Shed(code)`.

  Every submitted request gets exactly one of `Reject`, `Shed` or `Dispatch`, or is removed by `Cancel`. That's INV-6.
- **Admission order inside `Submit`** (FR-QUO-07, quota before capacity):
  1. too large → 429, permanent;
  2. daily cap → 429;
  3. bucket → 429 with `Retry-After`;
  4. tenant queue depth across pools (`max_queue_depth`) → 503 `queue_full`, with the reservation released in the same step;
  5. otherwise, enqueue on `(tenant, pool)` and dispatch if a slot is free.
- **Dispatch per pool:**
  - **Eligibility:** a tenant is eligible if its queue in the pool is not empty and it is under `max_concurrent`, counted across pools.
  - **Classes:** strict priority between classes, and DRR inside a class, over eligible tenants in sorted ID order.
  - **Deficit and quantum:** one deficit per `(tenant, pool)`. The quantum is per unit of weight (default 256; 4,096 until D-12).
  - **Top-up:** arithmetic, adding k rounds at once (section 9.1). Ineligible tenants get no quantum, and an empty queue resets the deficit.
  - **Serving:** a tenant is served while it can afford its head request, then the pointer moves on.
  - **Pool limit:** one pool, the static backend, with `FLOWGATE_POOL_MAX_INFLIGHT` slots. Phase 4 adds real pools.
- **Aging** (section 9.3): a request's effective class goes up one level per `aging_after_ms` its tenant goes unserved (D-12), at most to `high`. The tenant joins the ring of its head request's class.
- **Queue timeout:** a request that has waited `queue_timeout_ms` is shed with `Shed queue_timeout` (503), and its reservation is refunded.
- **`fifo` policy** (FR-SCH-12, section 9.5): one queue per pool in arrival order. A request whose tenant is at `max_concurrent` is skipped.
- **Deadlines:** `NextDeadline()` returns the earliest queue timeout or aging step, which is when the loop should send a `Tick`.
- **Determinism** (section 9.4):
  - no map iteration without sorting;
  - ties broken by `(arrival_seq, tenant_id)`;
  - no randomness needed in Phase 3, so the seed of FR-SCH-08 changes nothing yet.

### 4.6 Admission loop (`internal/admission`) **(+)**

One goroutine owns `sched.State` (FR-SCH-09). Events arrive on a bounded channel (NFR-09).

- **`Admit(ctx, req)`** sends `Submit` and waits for that request's action. If ctx ends first, it sends `Cancel`. If the request was already dispatched, it sends `Done(0)` instead.
- **`Done(id, actual)`** sends `Done`.
- **Ticks:** a timer fires a `Tick` at `NextDeadline()`.
- **Configuration:** each directory reload whose tenants or quota policies changed becomes a `Configure` (FR-QUO-05).
- **Clock:** time is Unix milliseconds from the loop's clock, never going backward. The pure core sees only the number.
- **Metrics:** after each step the loop publishes
  - `flowgate_queue_depth{tenant}`;
  - `flowgate_bucket_level{tenant}`;
  - `flowgate_inflight{pool}`;
  - `flowgate_queue_wait_seconds`;
  - `flowgate_shed_total{reason}`;
  - `flowgate_quota_rejections_total{tenant,code}`.

### 4.7 Edge responses (FR-QUO-02, 07, 08, FR-SCH-05, 06)

| Scheduler action | HTTP | `error.code` | `Retry-After` | Outcome (ledger) |
|---|---|---|---|---|
| Bucket can't cover the reservation | 429 | `rate_limit_exceeded` | seconds, from the refill rate | `rejected_quota` |
| Daily cap reached | 429 | `daily_quota_exceeded` | until UTC midnight | `rejected_quota` |
| Reservation above capacity | 429 | `request_exceeds_quota_capacity` | none (permanent) | `rejected_quota` |
| Tenant queue full | 503 | `queue_full` | 1 | `rejected_capacity` |
| Waited past `queue_timeout_ms` | 503 | `queue_timeout` | 1 | `shed` |

- **Response type:** 429s use `type: rate_limit_error`, which the OpenAI clients raise as `RateLimitError`.
- **Queue wait:** `X-Flowgate-Queue-Ms` and the ledger's `queue_wait_ms` now carry the real wait.

### 4.8 Settings

**Scheduler settings** (bootstrap environment until Phase 4 config snapshots, P3-Q4):

| Key | Default |
|---|---|
| `FLOWGATE_SCHED_POLICY` | `drr` (or `fifo`) |
| `FLOWGATE_SCHED_QUANTUM` | 256 tokens per unit of weight (D-12) |
| `FLOWGATE_SCHED_AGING_AFTER` | 10 s |
| `FLOWGATE_POOL_MAX_INFLIGHT` | 512 |

**Per-tenant quotas** live in `quota_policy` (section 5). They're edited with `PUT /admin/v1/tenants/{id}/quota` and loaded with the directory.

**Buckets live in memory, per process** (P3-Q6). A restart starts them full; the daily cap is seeded from the ledger. With several instances, each one enforces the full quota (risk R-1). v1 runs a single instance.

---

## 5. Tables (`00003_quota_policy.sql`)

```sql
CREATE TABLE quota_policy (
  tenant_id          uuid PRIMARY KEY REFERENCES tenant (id),
  tokens_per_minute  bigint CHECK (tokens_per_minute > 0),   -- NULL: unlimited (FR-QUO-09)
  burst_tokens       bigint CHECK (burst_tokens > 0),        -- NULL: unlimited
  daily_token_cap    bigint CHECK (daily_token_cap > 0),     -- NULL: none
  max_concurrent     int    CHECK (max_concurrent > 0),      -- NULL: unlimited
  max_queue_depth    int    NOT NULL DEFAULT 1000  CHECK (max_queue_depth > 0),
  queue_timeout_ms   int    NOT NULL DEFAULT 30000 CHECK (queue_timeout_ms > 0),
  default_max_tokens int    NOT NULL DEFAULT 1024  CHECK (default_max_tokens > 0),
  max_tokens_limit   int    CHECK (max_tokens_limit > 0),    -- NULL: none
  updated_at         timestamptz NOT NULL DEFAULT now(),
  CHECK ((tokens_per_minute IS NULL) = (burst_tokens IS NULL))
);
INSERT INTO quota_policy (tenant_id) SELECT id FROM tenant; -- existing tenants get the defaults
```

- **New tenants** get a default row, created with the tenant.
- **Defaults:** unlimited tokens and concurrency, a 1,000-deep queue, a 30 s queue timeout and `default_max_tokens` 1024.
- **Phase 4** moves this table into config versions.

---

## 6. Tests

`limiter` and `sched` tests are written first. Both packages must reach 90% coverage; the CI gate now bites.

| ID | Test | Covers |
|---|---|---|
| T3-01 | The worked example in spec 8, row by row, including `Retry-After` 7,500 ms → header `8` and the permanent reject | FR-QUO-01, 02, 08 |
| T3-02 | Bucket: unlimited policy, refill capped at capacity, debt delays the next reservation, policy change clamps the level, long idle doesn't overflow, exact integer results | FR-QUO-05, 06, 09 |
| T3-03 | Daily cap: counts reservations, rejects at the cap, settles to actual, resets at UTC midnight, starts from seeded usage | FR-QUO-04 |
| T3-04 | Property test (`rapid`): random reservations, settlements and time steps keep the level ≤ capacity and conserve tokens per request. The settled tokens in any window stay ≤ capacity + refill × window, plus the overruns settled in that window (the settle tolerance). | INV-2, INV-1, INV-3 |
| T3-05 | `sched` admission order: too large, daily, bucket, queue full; each releases or keeps its reservation correctly | FR-QUO-07, FR-SCH-05, 06 |
| T3-06 | Over `max_concurrent`, requests queue rather than get 429; the pool limit holds; queue timeout sheds and refunds; Cancel while queued refunds and never dispatches | FR-QUO-03, FR-SCH-04, 05 |
| T3-07 | DRR: dispatched tokens follow 2:1 weights within a stated bound; arithmetic top-up matches a slow, round-by-round reference DRR; an empty queue resets the deficit; ineligible tenants don't save up | FR-SCH-02 |
| T3-08 | Priority and aging: high before normal before low; `low` becomes `normal` after `aging_after`, then `high` after twice that, and never higher; a tenant that is being served, or held back by its own `max_concurrent`, does not age (D-12) | FR-SCH-03 |
| T3-09 | `fifo`: strict arrival order across tenants; a tenant at `max_concurrent` is skipped | FR-SCH-12 |
| T3-10 | Property test (`rapid`) on random event sequences: running per tenant ≤ `max_concurrent`, running per pool ≤ its limit, exactly one terminal action per request, conservation through settle, unknown IDs ignored | INV-4, INV-5, INV-6, INV-1 |
| T3-11 | **Determinism:** one fixed event list (thousands of events, both policies) run 100 times gives identical actions | INV-7, FR-SCH-08 |
| T3-12 | **Fairness (virtual clock):** tenant A sends 1,000 large requests, tenant B sends 10 small ones. Under `fifo`, B's p99 wait is high; under `drr` it stays below the stated bound (the longest service time of A's requests), also with aging on and with small requests for A (D-12). Both numbers go in `benchmarks.md`. | Acceptance |
| T3-13 | `Configure`: new weights and limits apply to waiting requests, never to running ones; levels are kept and clamped | FR-QUO-05 |
| T3-14 | Admission loop: Admit waits for dispatch; ctx ending while queued sends Cancel and refunds; Done frees the slot for the next request; the timer sheds on time; the channel is bounded | FR-SCH-09, NFR-09 |
| T3-15 | Edge: every row of table 4.7 (status, code, `Retry-After`, ledger outcome); a real `X-Flowgate-Queue-Ms`; reservation from `max_tokens`, the default and the limit | FR-TOK-02, FR-QUO-02, 07 |
| T3-16 | INV-8: under load with mixed outcomes, the settled tokens per tenant equal that tenant's ledger tokens | INV-8 |
| T3-17 | Migration 00003, store and admin `GET`/`PUT` quota: validation (tpm and burst together), defaults for new tenants, the change applies within one reload | FR-QUO-05 |
| T3-18 | The purity check still passes for `limiter` and `sched`; the coverage gate is ≥ 90% | spec 14.2, NFR-13 |

**Not a test:** the 100-stream overhead benchmark, rerun with the admission loop in the path as an alternating A/B against the Phase 2 binary, and recorded in `benchmarks.md`.

---

## 7. Acceptance checks and their evidence

| Spec acceptance check | Evidence |
|---|---|
| The spec 8 worked example passes as unit tests | T3-01 |
| Property tests for INV-2, INV-1, INV-6 and INV-4 | T3-04, T3-10 |
| Determinism: the same events and seed 100 times give identical actions | T3-11 |
| Fairness test, with the FIFO and DRR numbers recorded | T3-12, in `benchmarks.md` |
| No `time.Now`, `net/http` or database import in `sched` and `limiter` | `internal/archtest` (T3-18) |

---

## 8. Commit sequence

1. `test(limiter): bucket, retry-after, daily cap, properties (FR-QUO-01 to 09, INV-1, INV-2)` (red)
2. `feat(limiter): fixed-point token bucket and daily cap`
3. `test(sched): admission, DRR, priority, aging, fifo, properties, determinism, fairness` (red)
4. `feat(sched): pure scheduler with per-pool weighted DRR (FR-SCH-01 to 10, 12)`
5. `feat(db,tenant,admin): quota policies (migration 00003)`
6. `feat(admission): event loop around sched.State (FR-SCH-09)`
7. `feat(edge): reservations, 429/503 with reason codes, settlement (FR-TOK-02 to 04, FR-QUO-07)`
8. `docs: ADR-0006, Phase 3 benchmarks`

---

## 9. Open questions (answer before coding)

| ID | Question | Recommendation |
|---|---|---|
| P3-Q1 | Should the limiter be part of the scheduler's state machine, with `sched.State` owning the buckets, or a separate component that request goroutines call under a lock? | One state machine. Admission and settlement are then one ordered sequence of events: deterministic, lock-free, and exactly what replay needs. `limiter` stays a pure package that `sched` uses. |
| P3-Q2 | Where does the impure event loop live (goroutine, timer, channels)? | A new `internal/admission` package. `sched` must stay pure, and the edge shouldn't own the loop. |
| P3-Q3 | A request's `max_tokens` above the tenant's `max_tokens_limit`: cap the reservation, reject with 400, or rewrite `max_tokens` in the body? | Cap the reservation and leave the body alone. That's FR-TOK-02's "capped", and FR-EDG-13 forbids other body changes. A longer completion settles as debt (FR-TOK-03). |
| P3-Q4 | Scheduler settings (policy, quantum, aging, pool slots) before Phase 4's config snapshots? | Bootstrap environment variables for now; Phase 4 moves them into config versions. Switching `fifo`/`drr` then needs a restart until Phase 4. |
| P3-Q5 | Implement the daily cap (FR-QUO-04) now? | Yes. Keep it in memory per UTC day, seeded from the ledger at startup so a restart can't reset it. |
| P3-Q6 | Buckets live in process memory: a restart refills them, and several instances each enforce the full quota (R-1). OK for v1? | Yes, single instance as the spec says. Recorded in ADR-0006; revisit with an R-1 ADR before scaling out. |
| P3-Q7 | Retry placement (FR-SCH-11) has nothing to retry until Phase 4's failover. Build it now or then? | Then, with failover. The state is designed for it now: a front-of-queue insert with cost 0, keeping the original arrival time. |
