# Flowgate — Inference Gateway and Control Plane

**Document type:** Requirements and design specification
**Audience:** The developer (Bilal) and Claude Code
**Status:** v1.1 — ready for implementation (gap decisions D-1 to D-8 applied on 2026-10-22, see section 19)
**Working name:** Flowgate (change it at any time)

---

## 0. How to use this document

This document is the single source of truth for the project.

- Read sections 1 to 5 first. They explain *what* we build and *why*.
- Sections 6 to 13 give the exact requirements. Each has an ID (for example `FR-QUO-03`). Use the IDs in commit messages and tests.
- Section 15 gives the build phases. Build **one phase at a time**. Do not start a phase until the previous phase passes its acceptance checks.
- Section 16 gives rules for Claude Code.

If this document and the code disagree, stop and ask. Do not guess.

---

## 1. Summary

Flowgate is a **multi-tenant gateway** that sits in front of LLM backends (vLLM, llama.cpp, hosted APIs). Applications call Flowgate with the OpenAI-compatible API. Flowgate decides **who runs, when, and where**.

Flowgate gives a company five things:

1. **Fairness.** One noisy team cannot slow down the others.
2. **Cost control.** Quotas in tokens, and cost per tenant and model.
3. **Visibility.** Live latency, time to first token, queue depth, and spend.
4. **Safe rollout.** Weighted routing, canary splits, and failover between models and backends.
5. **Proof before change.** Replay real traffic against a new policy and see the effect before release.

**Core idea:** The scheduler is a **deterministic state machine**.

```
(state, event, time) → (new_state, actions)
```

It has no hidden I/O and no hidden clock. The same code runs in production, in unit tests, and in the replay simulator. This one rule makes the system testable, debuggable, and provable.

---

## 2. Problem statement

A team that runs LLMs for many users or many internal teams hits the same problems:

| Problem | Example |
|---|---|
| Noisy neighbor | One batch job sends 5,000 requests. Chat users wait 40 seconds. |
| Runaway cost | A bug loops and burns 200M tokens overnight. |
| No quotas | Quotas count requests. But one request can use 100 tokens or 100,000. |
| No visibility | Nobody can say who used the GPU, or why latency went up. |
| Unsafe rollout | A new model version goes to 100% of traffic at once. |
| Backend overload | The GPU KV cache is full. New requests make all requests slower. |
| Hard to test policy | Nobody knows what a new rate limit would have done to last week's traffic. |

---

## 3. Goals and non-goals

### 3.1 Goals

1. **Fair sharing** of backend capacity between tenants, with measured proof.
2. **Token-based** quotas, not request-based.
3. **Low overhead.** The gateway adds very little latency (see section 13).
4. **Determinism.** Same trace + same policy + same seed gives the same decisions.
5. **Correct streaming.** SSE passthrough works. A client disconnect cancels the upstream request.
6. **Accurate accounting.** Every request is in the usage ledger with token counts and cost.
7. **Replayable.** Record traffic. Replay it against a candidate policy.
8. **Demonstrable.** A load-test demo shows a visible noisy-neighbor fix without any GPU.

### 3.2 Non-goals (for v1)

- Running models. Flowgate does not do inference. It routes to backends.
- Prompt caching, semantic caching, and prompt rewriting.
- Content moderation and guardrails.
- Fine-tuning and model management.
- Payment and invoices. (An optional export to a billing engine is in section 18.)
- Kubernetes, service mesh, Kafka, and microservices. Add them only after a benchmark proves the need.

---

## 4. Users and use cases

| Actor | Goal |
|---|---|
| **Application developer** | Call one stable OpenAI-compatible endpoint with an API key. |
| **Platform engineer** | Define tenants, quotas, routes, and canary splits. Watch the system. |
| **Finance or team lead** | See cost per tenant and model. |
| **SRE** | Find out why latency went up. Shed load safely. Replay an incident. |

Key user stories:

- **US-1:** As a developer, I use my normal OpenAI client and only change the base URL and key.
- **US-2:** As a platform engineer, I give team A 2M tokens per minute and team B 500K, and neither can use more.
- **US-3:** As a platform engineer, when team A floods the system, team B's latency stays stable.
- **US-4:** As a platform engineer, I send 5% of traffic to a new model and watch its latency and errors.
- **US-5:** As an SRE, when a backend fails, traffic moves to another backend without client errors for new requests.
- **US-6:** As a platform engineer, I replay last Tuesday's traffic against a new quota policy and compare the results.
- **US-7:** As a team lead, I see how much each model cost my team this week.

---

## 5. System overview

### 5.1 Terms

| Term | Meaning |
|---|---|
| **Tenant** | A team or customer. The unit of quota and billing. |
| **API key** | Credential that belongs to one tenant. |
| **Model alias** | The name a client uses, for example `chat-large`. It maps to a route. |
| **Route** | A rule that maps a model alias to one or more backend pools. |
| **Backend** | One model server (for example one vLLM instance). |
| **Backend pool** | A group of backends that serve the same model. |
| **Token bucket** | A counter that refills at a fixed rate. It limits token use. |
| **Reservation** | Tokens taken from the bucket before a request runs. |
| **Settlement** | After the request ends: compare reserved tokens to real tokens, then refund or charge the difference. |
| **Admission control** | The decision to run, queue, or reject a request. |
| **Pressure signal** | A backend metric that shows load (queue length, KV-cache use). |
| **TTFT** | Time to first token. |
| **Trace** | A recorded list of requests (arrival time, tenant, sizes, outcomes). |
| **Replay** | Run a trace again against a different policy. |

### 5.2 Architecture

```mermaid
flowchart LR
    subgraph Clients
        A1[App A<br/>OpenAI client]
        A2[App B<br/>OpenAI client]
        ADM[Platform engineer<br/>dashboard]
    end

    subgraph Flowgate["Flowgate (modular monolith, Go)"]
        direction TB
        subgraph DP["Data plane"]
            GW[HTTP edge<br/>auth, parse, SSE proxy]
            QUO[Quota limiter<br/>token buckets]
            SCH[Scheduler core<br/>queues + fair dispatch<br/>deterministic]
            RTR[Router<br/>weights, canary, failover]
            HLT[Health + pressure<br/>collector]
            REC[Recorder<br/>ledger + traces]
        end
        subgraph CP["Control plane"]
            ADMIN[Admin API]
            CFG[Config snapshots<br/>versioned]
            REP[Replay simulator]
        end
    end

    DB[(PostgreSQL<br/>config, ledger, traces)]
    B1[Backend 1<br/>vLLM or mock]
    B2[Backend 2<br/>vLLM or mock]
    B3[Backend 3<br/>hosted API]
    UI[Next.js dashboard]
    PR[(Prometheus)]

    A1 --> GW
    A2 --> GW
    GW --> QUO --> SCH --> RTR
    RTR --> B1
    RTR --> B2
    RTR --> B3
    HLT -.->|scrape| B1
    HLT -.->|scrape| B2
    HLT --> SCH
    HLT --> RTR
    GW --> REC --> DB
    ADM --> UI --> ADMIN --> CFG --> DB
    CFG -.->|atomic snapshot swap| DP
    REP --> DB
    GW -.-> PR
    UI --> PR
```

**Key design choices:**

- One Go binary with clear module boundaries. Data plane and control plane split later.
- The **scheduler core is single-threaded** (one goroutine owns its state). Other goroutines send it events. This removes locks and makes decisions deterministic.
- The data plane works from an **immutable config snapshot**. If Postgres is down, the data plane keeps running with the last good snapshot.
- Postgres is the only datastore in v1.

### 5.3 Request lifecycle

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant GW as HTTP edge
    participant Q as Quota limiter
    participant S as Scheduler
    participant R as Router
    participant B as Backend
    participant L as Recorder

    C->>GW: POST /v1/chat/completions (stream=true)
    GW->>GW: Authenticate key, find tenant
    GW->>GW: Estimate prompt tokens, read max_tokens
    GW->>R: Pick pool (route hash, fixed from here on)
    R-->>GW: Pool
    GW->>Q: Reserve(tenant, prompt_est + max_tokens)
    alt quota exceeded
        Q-->>GW: Denied + retry_after
        GW-->>C: 429 + Retry-After
    else reserved
        Q-->>GW: Reservation ok
        GW->>S: Submit(request, pool)
        alt queue full or shed
            S-->>GW: Rejected
            GW->>Q: Release reservation
            GW-->>C: 503 + Retry-After
        else admitted
            S-->>GW: Dispatch(request)
            GW->>R: Pick least-loaded backend in pool
            R-->>GW: Backend 2
            GW->>B: Forward request
            B-->>GW: SSE chunks
            GW-->>C: SSE chunks (flush each)
            B-->>GW: Final chunk + usage
            GW->>Q: Settle(reserved, actual)
            GW->>S: Done(request)
            GW->>L: Write ledger row + trace row
        end
    end
    Note over C,B: If the client disconnects, GW cancels the upstream call.<br/>The scheduler gets Done(cancelled). The reservation is settled.
```

### 5.4 Request states

```mermaid
stateDiagram-v2
    [*] --> Received
    Received --> Rejected_Auth: bad or revoked key
    Received --> Rejected_Invalid: bad body, unknown or disallowed alias, too large
    Received --> Rejected_Quota: bucket empty, daily cap, or above capacity
    Received --> Rejected_Capacity: queue_full or no_backend
    Received --> Shed: pressure_shed
    Received --> Queued: reserved
    Queued --> Shed: queue_timeout
    Queued --> Cancelled: client left
    Queued --> Running: dispatched
    Running --> Streaming: first token
    Running --> Cancelled: client left
    Running --> Failed: backend error before first token
    Failed --> Queued: retry, front of tenant queue (once)
    Streaming --> Completed: final chunk
    Streaming --> Cancelled: client left
    Streaming --> Failed_Midstream: backend error after first token
    Rejected_Auth --> [*]
    Rejected_Invalid --> [*]
    Rejected_Quota --> [*]
    Rejected_Capacity --> [*]
    Shed --> [*]
    Failed --> [*]: retry used or no other healthy backend
    Completed --> [*]
    Cancelled --> [*]
    Failed_Midstream --> [*]
```

**Rule:** A request can be retried on another backend **only before the first token is sent** to the client. After that, a failure ends the stream with an error event. A retried request keeps its reservation and goes back to the **front** of its tenant's queue (FR-SCH-11).

**Final states** (INV-6: every request ends in exactly one):

| Final state | HTTP | Reason codes / notes |
|---|---|---|
| `Rejected_Auth` | 401 | No ledger row (FR-LED-01). |
| `Rejected_Invalid` | 400, 404, 413 | Bad body, unknown alias, alias not allowed for the tenant (FR-TEN-05), body too large (FR-EDG-12). |
| `Rejected_Quota` | 429 | Bucket empty (with `Retry-After`), `daily_quota_exceeded`, `request_exceeds_quota_capacity` (permanent, no `Retry-After`). |
| `Rejected_Capacity` | 503 | `queue_full`, `no_backend`, `ledger_backpressure` (the ledger buffer is nearly full, D-10). |
| `Shed` | 503 | `pressure_shed` (on arrival), `queue_timeout` (while queued). |
| `Failed` | 502 | Backend error before the first token, with the retry already used or no other healthy backend. |
| `Failed_Midstream` | SSE error event | The stream had already started. |
| `Cancelled` | none (client gone) | Client left while queued, running or streaming. |
| `Completed` | 200 | |

---

## 6. Domain model

```mermaid
erDiagram
    TENANT ||--o{ API_KEY : has
    TENANT ||--|| QUOTA_POLICY : "has active"
    TENANT ||--o{ REQUEST_RECORD : generates
    MODEL_ALIAS ||--o{ ROUTE : "mapped by"
    ROUTE ||--|{ ROUTE_TARGET : "splits to"
    ROUTE_TARGET }o--|| BACKEND_POOL : points_to
    BACKEND_POOL ||--|{ BACKEND : contains
    MODEL_ALIAS ||--o{ PRICE_ENTRY : "priced by"
    CONFIG_VERSION ||--o{ ROUTE : snapshots
    CONFIG_VERSION ||--o{ QUOTA_POLICY : snapshots
    REQUEST_RECORD }o--|| BACKEND : "served by"
    TRACE ||--|{ TRACE_ENTRY : contains
    REPLAY_RUN }o--|| TRACE : uses
    REPLAY_RUN }o--|| CONFIG_VERSION : "candidate policy"

    TENANT {
        uuid id PK
        text name
        int weight "fair share weight"
        text priority_class "high, normal, low"
    }
    API_KEY {
        uuid id PK
        uuid tenant_id
        bytea key_hash
        text prefix "for display"
        timestamptz revoked_at
    }
    QUOTA_POLICY {
        uuid id PK
        uuid tenant_id
        bigint tokens_per_minute "null = unlimited"
        bigint burst_tokens "null = unlimited"
        int max_concurrent "null = unlimited"
        int max_queue_depth
        int queue_timeout_ms
        int default_max_tokens
    }
    MODEL_ALIAS {
        uuid id PK
        text name "chat-large"
    }
    ROUTE {
        uuid id PK
        uuid model_alias_id
        uuid config_version_id
        text strategy "weighted, primary_failover"
    }
    ROUTE_TARGET {
        uuid id PK
        uuid route_id
        uuid pool_id
        int weight "0 to 1000"
        bool is_canary
    }
    BACKEND_POOL {
        uuid id PK
        text name
        int max_inflight "per backend default"
    }
    BACKEND {
        uuid id PK
        uuid pool_id
        text base_url
        text kind "vllm, openai_compat, mock"
        text state "healthy, degraded, down"
    }
    PRICE_ENTRY {
        uuid id PK
        uuid model_alias_id
        bigint input_pico_usd_per_token
        bigint output_pico_usd_per_token
        timestamptz effective_from
    }
    CONFIG_VERSION {
        uuid id PK
        int version
        text status "draft, active, retired"
        timestamptz activated_at
        text content_hash
    }
    REQUEST_RECORD {
        uuid id PK
        uuid tenant_id
        uuid request_id "gateway UUIDv7, unique per tenant"
        text client_request_id "from X-Request-Id, optional"
        text model_alias
        uuid backend_id
        int config_version
        int prompt_tokens
        int completion_tokens
        bigint cost_pico_usd
        text outcome
        timestamptz arrived_at
        int queue_wait_ms
        int ttft_ms
        int total_ms
    }
    TRACE {
        uuid id PK
        text name
        timestamptz from_time
        timestamptz to_time
    }
    TRACE_ENTRY {
        bigint id PK
        uuid trace_id
        int offset_ms "since trace start"
        uuid tenant_id
        text model_alias
        int prompt_tokens
        int max_tokens
        int completion_tokens
        int ttft_ms
        int total_ms
        text outcome
    }
    REPLAY_RUN {
        uuid id PK
        uuid trace_id
        uuid candidate_config_id
        bigint seed
        text result_hash
        jsonb summary
    }
```

### 6.1 Money rules

- **MR-1:** Store cost as **integer pico-USD** (10⁻¹² USD). Never use `float`.
- **MR-2:** Price entries are integer pico-USD **per token**. Examples: $0.50 per 1M tokens = 500,000 pico-USD per token. $0.0375 per 1M tokens = 37,500 pico-USD per token.
- **MR-3:** `cost = prompt_tokens × input_price + completion_tokens × output_price`. No rounding is needed.
- **MR-4:** The price in effect at `arrived_at` is used. Price entries are append-only.
- **MR-5:** An `int64` holds about $9.2M in pico-USD. That is ample for one request. Totals (rollups, usage export) are summed in Postgres `numeric`. Any sum in Go must check for overflow. Convert to USD only for display (dashboard, export).

---

## 7. Functional requirements

### 7.1 OpenAI-compatible edge (`EDG`)

| ID | Requirement |
|---|---|
| FR-EDG-01 | Support `POST /v1/chat/completions` with `stream=true` and `stream=false`. |
| FR-EDG-02 | Support `GET /v1/models`. It lists the model aliases the tenant may use. |
| FR-EDG-03 | Support `POST /v1/completions` (legacy). Lower priority. |
| FR-EDG-04 | Authenticate with `Authorization: Bearer <key>`. Store only key **hashes**. |
| FR-EDG-05 | The `model` field is a **model alias**. Flowgate rewrites it to the backend's real model name. |
| FR-EDG-06 | For streams, forward each SSE chunk and **flush at once**. Do not buffer. |
| FR-EDG-07 | **Client disconnect cancels the upstream request** within 100 ms. This frees backend capacity. |
| FR-EDG-08 | For streams, add `stream_options.include_usage = true` to the upstream request. Read real token counts from the last chunk. |
| FR-EDG-09 | If the backend gives no usage, count tokens from the response with the tokenizer and mark the record `usage_estimated = true`. |
| FR-EDG-10 | Return errors in the **OpenAI error format**: `{ "error": { "message", "type", "code" } }`. |
| FR-EDG-11 | Add headers to every response: `X-Flowgate-Request-Id`. Add `X-Flowgate-Queue-Ms` and `X-Flowgate-Backend` on non-stream responses. |
| FR-EDG-12 | Reject requests that are too large (max body size is configurable, default 4 MB). |
| FR-EDG-13 | Pass through the request body without changes, except `model` and `stream_options`. |

### 7.2 Tenants and keys (`TEN`)

| ID | Requirement |
|---|---|
| FR-TEN-01 | Each API key belongs to one tenant. A tenant can have many keys. |
| FR-TEN-02 | Keys can be created and revoked. A revoked key fails with `401` within 5 seconds, at most. |
| FR-TEN-03 | A key is shown **once**, at creation. After that, only its prefix is visible. |
| FR-TEN-04 | A tenant has a `weight` (fair share) and a `priority_class`. |
| FR-TEN-05 | A tenant can be limited to a set of model aliases. |
| FR-TEN-06 | A tenant can never see another tenant's data. Add a test for this. |

### 7.3 Token accounting (`TOK`)

| ID | Requirement |
|---|---|
| FR-TOK-01 | Before a request is admitted, estimate **prompt tokens** with a fast local tokenizer (or a calibrated `chars ÷ k` rule). |
| FR-TOK-02 | The **reservation** is `prompt_est + effective_max_tokens`. `effective_max_tokens` is the request's `max_tokens`, or the tenant default, whichever applies. It is capped by a tenant maximum. |
| FR-TOK-03 | After the request ends, **settle**: `actual = prompt_tokens + completion_tokens` from the backend. Refund `reserved − actual` to the bucket. If `actual > reserved`, charge the extra (the bucket may go negative, which delays the next request). |
| FR-TOK-04 | A cancelled or failed request settles with the tokens actually used (can be zero). |
| FR-TOK-05 | Track the **estimation error** (estimated prompt tokens versus real). Expose it as a metric. |

### 7.4 Quotas (`QUO`)

| ID | Requirement |
|---|---|
| FR-QUO-01 | Each tenant has a **token bucket**: capacity `burst_tokens`, refill `tokens_per_minute`. |
| FR-QUO-02 | A request is **denied** if the bucket cannot cover its reservation. The response is `429` with `Retry-After` computed from the refill rate. The value is deterministic. |
| FR-QUO-03 | Each tenant has `max_concurrent` (requests running at once). Excess requests go to the **queue**, not to `429`. |
| FR-QUO-04 | A tenant may have an optional **daily token cap**. At the cap, reject with `429` and code `daily_quota_exceeded`. |
| FR-QUO-05 | Quota changes take effect through a **new config snapshot**. In-flight requests are not affected. |
| FR-QUO-06 | The bucket uses an **injected clock**. No `time.Now()` inside the limiter. |
| FR-QUO-07 | **Policy distinction:** quota (a tenant's own limit) gives `429`. Capacity (system load) gives queueing, then `503`. Never mix them. |
| FR-QUO-08 | If the reservation is larger than the bucket capacity, reject at once with a **permanent** error (`request_exceeds_quota_capacity`). Do not send `Retry-After`. |
| FR-QUO-09 | `tokens_per_minute`, `burst_tokens` and `max_concurrent` may be **null, meaning unlimited** (used by the demo baseline). `max_queue_depth` and `queue_timeout_ms` are always set, so memory stays bounded (NFR-09). |

### 7.5 Scheduler and admission control (`SCH`)

| ID | Requirement |
|---|---|
| FR-SCH-01 | The scheduler has **one queue per (tenant, backend pool)**. Each pool is an independent dispatch domain. A request's pool is fixed at admission (FR-RTE-02). Per-tenant limits (`max_concurrent`, `max_queue_depth`) count across all pools. |
| FR-SCH-02 | Fair dispatch uses **weighted deficit round robin (DRR)** across the tenants of a pool. The cost of a request is its **reserved tokens**. The quantum per unit of `weight` is a snapshot setting (default 256 tokens). Deficit top-up is **arithmetic** (section 9.1), so one dispatch decision costs O(tenants), not O(cost ÷ quantum). |
| FR-SCH-03 | Priority classes: `high`, `normal`, `low`. **Strict priority** between classes, DRR within a class. Priority is per tenant; **aging** is per request: it moves a waiting request up one class for each set interval its tenant goes unserved, to stop starvation. A tenant takes part in the DRR ring of its **head request's effective class** (section 9.3). |
| FR-SCH-04 | Each backend pool has a **concurrency limit**. A request is dispatched only if its pool has capacity. A full pool never blocks a tenant's requests for other pools. |
| FR-SCH-05 | Each tenant has a `max_queue_depth` and `queue_timeout_ms`. If the queue is full, reject at once with `503`. If a request waits too long, **shed** it with `503`. |
| FR-SCH-06 | Every rejection has a clear **reason code**: `queue_full`, `queue_timeout`, `pressure_shed`, `no_backend`. |
| FR-SCH-07 | The scheduler core is a **pure state machine**: `Step(state, event, now) → (state, actions)`. It does no I/O. It does not call `time.Now()`. It does not use global randomness. |
| FR-SCH-08 | Given the same sequence of events and the same seed, the scheduler gives the same actions. A test proves this. |
| FR-SCH-09 | The scheduler runs in **one goroutine**. Other goroutines send events through a channel. |
| FR-SCH-10 | The same scheduler core is used by the **replay simulator** (see 7.8). |
| FR-SCH-11 | **Retry placement:** a request that failed before its first token and gets its one retry (FR-RTE-05) keeps its reservation. It goes back to the **front** of its tenant's queue, in the same pool or the next pool of a `primary_failover` route. Its DRR cost is 0, because it already paid. Its `queue_timeout_ms` counts from the original arrival. |
| FR-SCH-12 | **Scheduling policy** is a snapshot setting, `scheduler.policy`: `drr` (default) or `fifo`. `fifo` keeps one queue per pool in arrival order and ignores tenant, weight and priority class (section 9.5). It exists for the demo baseline and for replay comparisons. Both policies live in `internal/sched` and obey FR-SCH-07. |

**Why DRR:** A tenant that sends many large requests spends its deficit fast. A tenant that sends few requests keeps a low wait time. This is the fix for the noisy-neighbor problem.

```mermaid
flowchart TD
    S[Dispatch tick<br/>for one pool] --> P{Pool has<br/>free capacity?}
    P -- No --> W[Wait for next event]
    P -- Yes --> C{Highest priority class<br/>with an eligible tenant?}
    C -- None --> W
    C -- Found --> D[Next eligible tenant in this class<br/>weighted DRR, sorted ID order]
    D --> F{Deficit >= cost<br/>of head request?}
    F -- Yes --> H[Dispatch head request<br/>deficit -= cost]
    H --> S
    F -- No --> N{Another eligible tenant<br/>left in this round?}
    N -- Yes --> D
    N -- No --> G[Top up every eligible tenant<br/>by k rounds of quantum at once]
    G --> D
```

**Eligible** means the tenant's queue in this pool is not empty and the tenant is under `max_concurrent`. Every path either dispatches a request, tops up so the next step can dispatch, or waits. So a tick always ends (section 9.1).

### 7.6 Routing, canary, and failover (`RTE`)

| ID | Requirement |
|---|---|
| FR-RTE-01 | A route maps a model alias to **one or more targets** (backend pools), each with a **weight** (0–1000). |
| FR-RTE-02 | Target choice is **deterministic**: `hash(seed, tenant_id, request_key) mod total_weight`. Same inputs give the same target. The choice is made **at admission**, before queueing, because it does not depend on load. The chosen pool fixes the request's scheduler queue (FR-SCH-01). |
| FR-RTE-03 | **Canary stickiness:** by default the request key is `tenant_id`, so a tenant stays on one target. It can also be `request_id` (per-request split). |
| FR-RTE-04 | A target can be marked `is_canary`. The dashboard shows canary metrics next to the baseline (latency, error rate, tokens per second). |
| FR-RTE-05 | **Failover:** if the chosen backend is `down`, or fails **before the first token**, retry **once** on another healthy backend **in the same pool**. Only a `primary_failover` route may fall back to its next pool. A `weighted` route never moves a request to another target, so a request never silently changes model version. If no other healthy backend is available, the request ends as `Failed` (502). |
| FR-RTE-06 | Inside a pool, pick the backend with the **fewest in-flight requests** (least-loaded). Break ties by backend ID. |
| FR-RTE-07 | A **circuit breaker** marks a backend `down` after N failures in a time window. It tries a probe request after a cool-down (half-open state). |
| FR-RTE-08 | Route changes use a **new config snapshot**. In-flight requests finish on their original target. |
| FR-RTE-09 | One-click **rollback** activates the previous config version. |

```mermaid
flowchart LR
    R[Request<br/>alias chat-large] --> H[hash seed + tenant]
    H --> W{Weighted pick}
    W -->|95%| P1[Pool: model-v1]
    W -->|5% canary| P2[Pool: model-v2]
    P1 --> L1[Least-loaded healthy backend]
    P2 --> L2[Least-loaded healthy backend]
    L1 -->|fails before first token| F[Retry once on another<br/>backend in the same pool]
    L2 -->|fails before first token| F
```

### 7.7 Health, pressure, and load shedding (`HLT`)

| ID | Requirement |
|---|---|
| FR-HLT-01 | The collector checks each backend with an **active health probe** (default every 5 s) and by **passive observation** (errors on live requests). |
| FR-HLT-02 | For `vllm` backends, scrape `/metrics`. Read: running requests, waiting requests, and **KV-cache usage**. |
| FR-HLT-03 | Each backend has a **pressure score** from 0.0 to 1.0. It is a documented function of the signals. |
| FR-HLT-04 | When the pool pressure is above a **soft threshold**, the scheduler **reduces dispatch rate** (lower effective concurrency). |
| FR-HLT-05 | Above a **hard threshold**, the scheduler **sheds** the lowest priority class first (`pressure_shed`), then the next. High priority is shed last. |
| FR-HLT-06 | Pressure input is an **event** to the scheduler (`PressureUpdated`). It is not read directly. This keeps the core deterministic and replayable. |
| FR-HLT-07 | Shedding has **hysteresis**: the system stops shedding only when pressure drops below a lower threshold. This prevents flapping. |
| FR-HLT-08 | If the scrape fails, fall back to **in-flight count** as the pressure signal. |

### 7.8 Trace recording and replay (`TRC`)

| ID | Requirement |
|---|---|
| FR-TRC-01 | The recorder writes a **trace entry** for every request: time offset, tenant, model alias, prompt tokens, `max_tokens`, completion tokens, TTFT, total time, outcome. |
| FR-TRC-02 | **Prompt text is not stored by default.** Only sizes and timing are stored. Content capture is an opt-in setting per tenant. |
| FR-TRC-03 | A trace can be created from a **time range** of recorded traffic, or imported from a file (JSONL). |
| FR-TRC-04 | **Replay (simulation mode):** run the trace through the **same scheduler core** under a **virtual clock**, against a **backend model**. No real backend and no real waiting. |
| FR-TRC-05 | The **backend model** is a simple, documented latency model per pool: `ttft = base + a × prompt_tokens`, `decode time = completion_tokens ÷ tokens_per_second(concurrency)`, with a capacity limit. Parameters can be **fitted from the trace**. |
| FR-TRC-06 | A replay takes a **candidate config** (quotas, weights, routes, thresholds) and a **seed**. |
| FR-TRC-07 | A replay output includes, per tenant: p50/p95/p99 TTFT, p50/p99 total time, queue wait, rejection and shed counts by reason, token use, cost, and pool utilization. |
| FR-TRC-08 | The same trace + same config + same seed gives **byte-identical output** (same `result_hash`). |
| FR-TRC-09 | **Compare view:** baseline (recorded or replayed under the current config) versus candidate, with differences. |
| FR-TRC-10 | **Live replay mode (optional):** send the trace to a real or mock backend with time compression (for example 10×). |
| FR-TRC-11 | The simulator reports a **fidelity check**: replaying the trace under the **current** config should reproduce the recorded p50 TTFT within a documented tolerance. If not, show a warning. |

```mermaid
flowchart LR
    LIVE[Live traffic] --> REC[Recorder]
    REC --> TR[(Trace)]
    TR --> SIM
    CAND[Candidate config<br/>new quotas, weights, routes] --> SIM
    SEED[Seed] --> SIM
    subgraph SIM["Replay simulator"]
        VC[Virtual clock] --> CORE[Scheduler core<br/>same code as production]
        BM[Backend latency model<br/>fitted from trace] --> CORE
    end
    SIM --> OUT[Result: latency, rejects,<br/>cost, utilization<br/>+ result_hash]
    OUT --> CMP[Compare with baseline]
```

### 7.9 Usage ledger and cost (`LED`)

| ID | Requirement |
|---|---|
| FR-LED-01 | Every request that **passes authentication** (even rejected ones) creates a **request record** with outcome and timing. Requests that fail authentication have no tenant. They are counted in metrics and structured logs only, never in the ledger. |
| FR-LED-02 | The record is **idempotent** by `(tenant_id, request_id)`. A repeated write changes nothing. Flowgate generates `request_id` (UUIDv7) when the request arrives and returns it in `X-Flowgate-Request-Id`. This guards against duplicate writes from batch retries and spool replay. A client's `X-Request-Id`, if sent, is stored as `client_request_id` for correlation only. It does not dedupe requests. |
| FR-LED-03 | Cost is computed with the price entry in effect at arrival (section 6.1). |
| FR-LED-04 | Writes are **asynchronous and batched** (flush at least once per second, or at N records). A full buffer **drops the oldest trace entries first, never ledger rows**; if ledger rows would be lost, apply backpressure and log an alert. |
| FR-LED-05 | A **local spool file** protects against loss when Postgres is unavailable. The writer replays it when Postgres returns. (Phase 7.) |
| FR-LED-06 | Provide rollups per tenant, per model, and per hour for the dashboard. |
| FR-LED-07 | Export: `GET /admin/v1/usage?from=&to=&group_by=` returns tokens and cost. |

### 7.10 Control plane and config (`CFG`)

| ID | Requirement |
|---|---|
| FR-CFG-01 | All policy (tenants, quotas, routes, prices, thresholds) belongs to a **config version**. A version is immutable once activated. |
| FR-CFG-02 | **Activate** swaps the data plane to the new snapshot **atomically**. |
| FR-CFG-03 | The data plane polls Postgres (or uses `LISTEN/NOTIFY`) and applies a new version within 2 seconds. |
| FR-CFG-04 | If Postgres is down, the data plane **keeps serving** with the last good snapshot. |
| FR-CFG-05 | The admin API is protected by a **separate admin key**, not by tenant keys. |
| FR-CFG-06 | Every config activation is written to an **audit log** (who, when, diff). |
| FR-CFG-07 | **Validate** a draft config before activation (for example weights sum, pools exist, no tenant without a route). |

### 7.11 Dashboard (`UI`)

| ID | Requirement |
|---|---|
| FR-UI-01 | **Live view:** requests per second, tokens per second, in-flight, queue depth per tenant, p50/p99 TTFT, error rate. |
| FR-UI-02 | **Tenants view:** quota usage (bucket level), spend, rejections. Edit quotas and weights (as a draft config). |
| FR-UI-03 | **Routes view:** weights, canary share, backend health and pressure. One-click rollback. |
| FR-UI-04 | **Cost view:** spend per tenant and model, per hour and per day. |
| FR-UI-05 | **Traces and replay view:** pick a trace and a candidate config, run, and see the compare report. |
| FR-UI-06 | **Demo view:** start the noisy-neighbor demo and watch the effect with and without fair scheduling. |

---

## 8. Token bucket semantics

```
capacity        = burst_tokens
refill_per_ms   = tokens_per_minute / 60000
level(t)        = min(capacity, level(t0) + refill_per_ms × (t − t0))
```

**Reserve:** if `level ≥ reservation`, then `level −= reservation`. Else deny.

**Retry-After:** `ceil((reservation − level) ÷ refill_per_ms)` milliseconds, rounded up to whole seconds for the header.

**Settle:** `level += reservation − actual`, then cap at `capacity`. If `actual > reservation`, the level can go below zero (debt). Debt blocks new reservations until the bucket refills above the needed amount.

**Worked example**

Tenant B: `burst = 10,000`, `refill = 6,000 tokens/min` (= 0.1 token/ms).

| Time | Event | Level |
|---|---|---|
| 0 s | start | 10,000 |
| 0 s | request: prompt est 800, max_tokens 1,200 → reserve 2,000 | 8,000 |
| 4 s | request ends. Actual = 800 + 350 = 1,150. Refund 850. Refill +400 | 9,250 |
| 4 s | request: prompt est 8,000, max_tokens 2,000 → reserve 10,000 | **Denied** (level 9,250 is below 10,000) |
| 4 s | `Retry-After` = (10,000 − 9,250) ÷ 0.1 = 7,500 ms → header `8` | — |
| 4 s | request: prompt est 9,500, max_tokens 1,000 → reserve 10,500 | **Permanent reject**: above capacity 10,000 (FR-QUO-08) |

The last case can **never** succeed, so the edge returns `request_exceeds_quota_capacity` with no `Retry-After`.

---

## 9. Scheduling semantics

### 9.1 Weighted DRR

DRR runs separately in each backend pool (FR-SCH-01). For each tenant `i` with weight `w_i` in a pool:

- A tenant is **eligible** if its queue is not empty and it is under `max_concurrent`. Ineligible tenants are skipped and receive no quantum, so they cannot save up.
- Each round, add `quantum × w_i` to each eligible tenant's **deficit counter**. `quantum` is a snapshot setting (default 256 tokens per unit of weight).
- **Keep the quantum near the size of a typical request.** A tenant keeps its turn while its deficit covers its head request, so with a full pool it takes a quantum's worth of slots in a row as they free up. A quantum far above its requests makes the other tenants wait for all of them. The arithmetic top-up makes a small quantum cost nothing extra (D-12).
- Dispatch head-of-queue requests while `deficit ≥ cost` (cost = reserved tokens, or 0 for a retry, FR-SCH-11). Subtract the cost on dispatch.
- If a tenant's queue is empty, reset its deficit to 0 (no saving up).
- **Arithmetic top-up.** If no eligible tenant in the class can afford its head request, do not loop round by round. Compute `k = min over eligible tenants of ceil((cost_i − deficit_i) ÷ (quantum × w_i))` and add `k × quantum × w_i` to every eligible tenant at once. This skips the rounds in which nobody could dispatch, so one decision costs O(tenants).
- A tick always ends. Each step dispatches a request, tops up so the next step can dispatch, or waits for the next event (pool full, or no eligible tenant).

### 9.2 Why it fixes the noisy neighbor

Tenant A sends 100 large requests. Tenant B sends 1 small request. With a plain FIFO queue, B waits behind all of A. With DRR, B's request is picked in the **next round**, because B has a full quantum and a small cost.

### 9.3 Aging

If a request waits longer than `aging_after_ms` in class `low`, treat it as `normal`. After another interval, treat it as `high`. A request is never promoted above `high`.

**Waiting counts only while the tenant is starving.** A request's wait for aging starts at the latest of its arrival, its tenant's last dispatch in that pool, and the last time its tenant came back under `max_concurrent`. A tenant that is being served, or is held back by its own limit, is not starving. Otherwise a backlog that waits longer than `aging_after_ms` would rise above the new requests of the other tenants in its class, and undo DRR (D-12).

Each request has an **effective class**: its tenant's class, raised by aging. A tenant's queue is ordered by arrival, so its head request always has the highest effective class in that queue. The tenant takes part in the DRR ring of that class, so one deficit counter per tenant is enough. Shedding (section 10) uses the effective class, so aged requests are protected.

### 9.4 Determinism rules

- Iterate tenants in **sorted ID order**. Never iterate over a Go map without sorting.
- Break all ties by `(arrival_seq, tenant_id)`.
- Time comes only from events (`event.at`). There is no wall clock in the core.
- Random choices use a **seeded PRNG** owned by the state.

### 9.5 FIFO policy (baseline)

With `scheduler.policy = fifo` (FR-SCH-12), each pool has one queue in arrival order (`arrival_seq`). Tenant, weight and priority class are ignored for ordering. Pool capacity still applies. If a per-tenant limit is set and the head request's tenant is at `max_concurrent`, take the next request in arrival order. FIFO exists so the demo and replay can show the noisy-neighbor problem. It is not meant for production.

---

## 10. Pressure and shedding semantics

```
pressure(backend) = max(
    kv_cache_usage,                       # 0.0 – 1.0, from vLLM
    waiting_requests / max_waiting,       # clamp 0 – 1
    inflight / max_inflight               # clamp 0 – 1
)
pressure(pool) = mean of backend pressures (healthy backends only)
```

| Pool pressure | Action |
|---|---|
| below `soft` (default 0.75) | Normal dispatch. |
| `soft` to `hard` (0.75 – 0.92) | Reduce effective pool concurrency by a factor. Queue grows. |
| above `hard` (0.92) | Shed new `low` class requests. If still above `hard` after a hold time, shed `normal`. |
| below `resume` (default 0.65) | Stop shedding (hysteresis). |

```mermaid
stateDiagram-v2
    [*] --> Normal
    Normal --> Throttled: pressure > soft
    Throttled --> Normal: pressure < resume
    Throttled --> Shedding_Low: pressure > hard
    Shedding_Low --> Shedding_Normal: pressure > hard for hold_ms
    Shedding_Normal --> Shedding_Low: pressure < hard
    Shedding_Low --> Throttled: pressure < resume
```

Shedding uses each request's **effective class** (section 9.3). All thresholds are part of the config snapshot. The formula is a starting point. Document any change in an ADR.

---

## 11. Mock backend (required)

A **mock backend** lets us develop, test, and demo without a GPU.

| ID | Requirement |
|---|---|
| FR-MCK-01 | A standalone binary that speaks the OpenAI chat API with SSE streaming. |
| FR-MCK-02 | Configurable: base TTFT, TTFT per prompt token, decode tokens per second, **max concurrent decodes**, and a **slowdown factor** as concurrency rises (to imitate GPU contention). |
| FR-MCK-03 | Exposes a **vLLM-style `/metrics`** endpoint: running, waiting, KV-cache usage (simulated). |
| FR-MCK-04 | Can inject faults: error rate, slow start, crash after N tokens, and full outage. |
| FR-MCK-05 | Is deterministic with a seed. |
| FR-MCK-06 | Returns `usage` in the last chunk. |

This mock is also the basis of the **backend latency model** (FR-TRC-05).

---

## 12. Invariants (must always be true)

These are checked by tests and by runtime assertions or a background checker.

| ID | Invariant |
|---|---|
| INV-1 | **Token conservation:** for every request, `reserved − refunded + extra_charged = actual`. No tokens are created or lost. |
| INV-2 | A tenant's bucket level never exceeds `capacity`. |
| INV-3 | A tenant's **tokens dispatched** in any window never exceed `capacity + refill × window` (plus a documented settle tolerance). |
| INV-4 | The number of running requests per tenant never exceeds `max_concurrent`. |
| INV-5 | The number of running requests per pool never exceeds the pool's effective limit. |
| INV-6 | Every request that enters the system ends in **exactly one** final state. No request is lost. No request has two final states. |
| INV-7 | Same events + same seed → same scheduler actions (determinism). |
| INV-8 | Sum of ledger tokens per tenant equals the sum of settled tokens (reconciliation). |
| INV-9 | No tenant can read another tenant's data or use another tenant's quota. |
| INV-10 | A request is retried at most **once**, and never after the first token was sent. |

---

## 13. Non-functional requirements

| ID | Area | Requirement (measure and publish the real numbers) |
|---|---|---|
| NFR-01 | Overhead | Gateway adds **under 5 ms at p99** (excluding queue wait) to TTFT with the mock backend at 1,000 concurrent streams. |
| NFR-02 | Concurrency | Hold **at least 10,000 concurrent SSE streams** on one node. |
| NFR-03 | Throughput | Handle **at least 5,000 requests/s** of short requests against the mock backend. |
| NFR-04 | Streaming | Inter-chunk delay added by the proxy is under 1 ms at p99. |
| NFR-05 | Cancel | Upstream cancellation within 100 ms after client disconnect. |
| NFR-06 | Config | New config snapshot applied within 2 s. No dropped requests during a swap. |
| NFR-07 | Replay speed | Simulate **1 million trace entries in under 60 s** on a laptop. |
| NFR-08 | Determinism | 100 replays of the same input give one `result_hash`. |
| NFR-09 | Memory | Memory use is bounded: queues have max depth, buffers have max size. |
| NFR-10 | Security | Key hashes only. No prompts in logs by default. TLS in production. Separate admin key. |
| NFR-11 | Observability | Prometheus metrics, structured logs, OpenTelemetry traces with the request ID. |
| NFR-12 | Operability | One `docker compose up` starts gateway, Postgres, mock backends, Prometheus, and dashboard. |
| NFR-13 | Code quality | Lint and tests run in CI. `internal/sched` and `internal/limiter` have at least 90% coverage. Race detector is on. |

These targets are goals. If a target is not met, record the real number and the reason in `docs/benchmarks.md`.

**Key metrics to expose:**
`flowgate_requests_total{tenant,model,outcome}`, `flowgate_queue_depth{tenant}`, `flowgate_queue_wait_seconds`, `flowgate_ttft_seconds`, `flowgate_inflight{pool}`, `flowgate_tokens_total{tenant,model,kind}`, `flowgate_bucket_level{tenant}`, `flowgate_shed_total{reason}`, `flowgate_backend_pressure{backend}`, `flowgate_token_estimate_error`.

---

## 14. Technology and repository

### 14.1 Stack

| Layer | Choice | Reason |
|---|---|---|
| Data plane and control plane | Go | Strong concurrency, low latency, simple deploys. |
| HTTP | `net/http` with `chi` | Full control of streaming and flush. |
| Upstream client | `net/http` transport, tuned | Reuse connections. Cancel by context. |
| Database | PostgreSQL 16 | Config, ledger, traces. |
| DB access | `pgx` + `sqlc` | Type-safe SQL. |
| Migrations | `goose` | Versioned SQL. |
| Tokenizer | Fast approximate tokenizer in Go (calibrated against backend usage) | Needed before dispatch. Exact count comes from the backend. |
| Metrics and traces | Prometheus client, OpenTelemetry | Standard tools. |
| Dashboard | Next.js + TypeScript + Tailwind + Recharts | Live charts. |
| Load testing | Custom Go load generator (`cmd/loadgen`) | Needs SSE and per-tenant profiles. |
| Testing | `testing`, `testify`, `rapid` (property tests), `testcontainers-go` | Real Postgres in tests. |
| Local run | Docker Compose | One command. |
| Local dev | Native Windows, MinGW-w64 `gcc` (cgo, needed for `-race`), Docker Desktop | Matches the developer's machine. Linux CI is the final authority. |

**Not in v1:** Redis, Kafka, Kubernetes, service mesh. Add them only with a benchmark in `docs/benchmarks.md` and an ADR.

### 14.2 Repository layout

```
flowgate/
├─ cmd/
│  ├─ flowgate/            # gateway binary (data plane + control plane roles by flag)
│  ├─ mockbackend/         # mock OpenAI-compatible backend
│  └─ loadgen/             # load generator with tenant profiles
├─ internal/
│  ├─ edge/                # HTTP handlers, SSE proxy, auth middleware
│  ├─ tenant/              # tenants, keys, policies
│  ├─ tokens/              # tokenizer + estimation + settlement
│  ├─ limiter/             # token bucket. PURE. Injected clock.
│  ├─ sched/               # scheduler core. PURE. Step(state,event,now).
│  ├─ admission/           # the one goroutine that owns sched's state: event channel, timer, metrics
│  ├─ route/               # weighted pick, canary, failover, circuit breaker
│  ├─ health/              # probes, vLLM metrics scrape, pressure score
│  ├─ record/              # ledger writer, trace writer, spool
│  ├─ config/              # snapshots, activation, validation, audit
│  ├─ replay/              # simulator, backend latency model, compare report
│  ├─ admin/               # admin API
│  ├─ backendmodel/        # backend latency and contention model. PURE. Used by the mock and by replay.
│  ├─ mockbackend/         # mock backend server around backendmodel
│  ├─ archtest/            # purity and forbidden-import checks (test only)
│  ├─ smoketest/           # compose smoke test (build tag `smoke`)
│  └─ platform/            # bootstrap config, db, logging, migrations, HTTP server, metrics, tracing
├─ migrations/
├─ deploy/                 # files the Compose services mount (Prometheus config)
├─ web/                    # Next.js dashboard
├─ testdata/
│  ├─ archtest/            # fixture packages that must fail the purity check
│  ├─ traces/              # sample traces (JSONL)
│  └─ golden/              # golden replay and mock results
├─ docs/
│  ├─ requirements.md      # this file
│  ├─ plans/               # approved plan per phase
│  ├─ decisions/           # ADRs
│  ├─ benchmarks.md
│  └─ demo.md
├─ docker-compose.yml
├─ Makefile
└─ CLAUDE.md
```

**Rule:** `internal/sched`, `internal/limiter` and `internal/backendmodel` must not import `edge`, `record`, `config`, `platform`, database packages, or `net/http`. They must not call `time.Now()`. A CI check (`internal/archtest`) enforces this.

---

## 15. Build phases

Build in order. Each phase ends with **acceptance checks**. Do not skip them.

```mermaid
flowchart LR
    P0[Phase 0<br/>Foundation + mock backend] --> P1[Phase 1<br/>Streaming proxy]
    P1 --> P2[Phase 2<br/>Tenants, keys, ledger]
    P2 --> P3[Phase 3<br/>Quotas + scheduler core]
    P3 --> P4[Phase 4<br/>Routing, canary, health, shedding]
    P4 --> P5[Phase 5<br/>Traces + replay]
    P5 --> P6[Phase 6<br/>Dashboard + demo]
    P6 --> P7[Phase 7<br/>Hardening + benchmarks]
```

### Phase 0 — Foundation and mock backend

**Build:** repo layout, Docker Compose (Postgres, Prometheus), config loader, structured logging, migration runner, health endpoint, CI with race detector, and the **mock backend** (FR-MCK-01 to FR-MCK-06).

**Accept when:**
- `docker compose up` starts all services.
- The mock backend streams tokens at the configured rate (test it).
- With a fixed seed, the mock backend gives identical output twice.
- CI runs lint, tests, and the forbidden-import check.

### Phase 1 — Passthrough streaming proxy

**Build:** `POST /v1/chat/completions` (stream and non-stream), `GET /v1/models`, single static backend, SSE flush per chunk, cancellation propagation, OpenAI error format, request ID, basic Prometheus metrics (TTFT, latency).

**Accept when:**
- The official OpenAI Python or JS client works against Flowgate with only a base URL change.
- Chunks arrive at the client without buffering (test the inter-chunk delay).
- A client disconnect cancels the upstream call within 100 ms (test with the mock backend's active-stream counter).
- Proxy overhead at p99 is measured and recorded in `docs/benchmarks.md`.

### Phase 2 — Tenants, keys, and usage ledger

**Build:** tenants, hashed API keys, key revoke, auth middleware, model aliases, price entries, token counting (backend usage with `include_usage`, tokenizer fallback), request records (idempotent), async batched writer, usage export endpoint.

**Accept when:**
- A wrong or revoked key returns `401` (revoke applies within 5 s).
- Every authenticated request (success, rejected, cancelled) has exactly one ledger row. Auth failures appear only in metrics and logs. (INV-6, FR-LED-01)
- Cost equals tokens × price in integer pico-USD. A test checks several cases, including a price below one nano-USD per token (for example $0.0375 per 1M tokens).
- A tenant isolation test passes. (FR-TEN-06)
- A crash test: kill the gateway during load. Rows may be lost only within the documented flush window. Measure the loss window and write it in `docs/benchmarks.md`.

### Phase 3 — Quotas and scheduler core

**Build:** `internal/limiter` (token bucket, reserve, settle, retry-after), `internal/sched` (per-tenant queues, weighted DRR, priority classes, aging, concurrency limits, queue timeout), the event loop that connects them to the edge, and `429` / `503` behavior with reason codes.

**Accept when:**
- The worked example in section 8 passes as unit tests (including `request_exceeds_quota_capacity`).
- Property tests: bucket level never exceeds capacity (INV-2); token conservation (INV-1); no request is lost (INV-6); running per tenant never exceeds `max_concurrent` (INV-4).
- **Determinism test:** feed the same event list and seed 100 times. All action lists are identical. (INV-7)
- **Fairness test (virtual clock):** tenant A sends 1,000 large requests, tenant B sends 10 small ones. With FIFO, B's p99 wait is high. With DRR, B's p99 wait stays below a stated bound. Both numbers are recorded.
- No `time.Now()`, no `net/http`, and no database import inside `sched` and `limiter` (CI check).

### Phase 4 — Routing, canary, health, and shedding

**Build:** model alias → route → pools, weighted deterministic pick, canary stickiness, least-loaded backend choice, failover before first token, circuit breaker, active and passive health checks, vLLM metrics scrape, pressure score, soft and hard thresholds with hysteresis, `PressureUpdated` events into the scheduler, config snapshots with atomic activation and rollback, audit log.

**Accept when:**
- A 90/10 split gives 90% ± 2% of tenants or requests on each target over a large sample. The same input always gives the same target.
- Kill a backend during load: new requests move to another backend. No request is retried after its first token. (INV-10)
- The circuit breaker opens, goes half-open, and closes in a test with fault injection.
- Raise the mock backend's KV-cache usage: the gateway first throttles, then sheds `low`, then `normal`. It stops shedding only after pressure drops below `resume`. (FR-HLT-04 to FR-HLT-07)
- Activate a new config with no dropped requests. Roll back in one call.
- If Postgres is stopped, the gateway keeps serving. (FR-CFG-04)

### Phase 5 — Traces and replay simulator

**Build:** trace recorder, trace import and export (JSONL), backend latency model with fit-from-trace, virtual-clock harness that runs the **production scheduler core**, replay runner, result summary and `result_hash`, compare report, fidelity check.

**Accept when:**
- The same trace + config + seed gives the same `result_hash` 100 times. (NFR-08)
- Replay of 1 million entries finishes in under 60 s. (NFR-07)
- Replaying a trace under the **current** config reproduces the recorded p50 TTFT within the documented tolerance. (FR-TRC-11)
- A golden test: a small trace with a known candidate policy gives a stored expected result.
- The replay package imports the same `internal/sched` as production. (No copy of the logic.)

### Phase 6 — Dashboard and demo

**Build:** live view, tenants view, routes view, cost view, traces and replay view, demo view, `loadgen` with tenant profiles, `docs/demo.md`.

**Accept when:** the demo runs from one command and shows the following sequence.

1. **Baseline.** Fair scheduling is **off** (`scheduler.policy = fifo`, quota fields null, per FR-SCH-12 and FR-QUO-09). Tenant A (noisy) sends 10× traffic. Tenant B's p99 TTFT rises sharply. The dashboard shows it.
2. **Fix.** Activate the new config (DRR + quotas). Tenant B's p99 TTFT returns to near its idle level. Tenant A is limited and gets `429` and queueing.
3. **Canary.** Send 5% to a slower canary pool. The dashboard shows the canary's higher latency. Roll back in one click.
4. **Replay.** Replay the recorded trace against a stricter policy. The compare report shows the change in latency, rejects, and cost.

The demo records the numbers for each step in `docs/benchmarks.md`.

### Phase 7 — Hardening and benchmarks

**Build:** NFR-01 to NFR-07 benchmarks, local spool for the ledger (FR-LED-05), chaos tests, memory bounds, rate limiting on the admin API, optional split of data plane and control plane into two binaries, README with a 2-minute quick start and architecture diagram, ADRs for every major decision.

**Accept when:**
- All NFR numbers are measured and published.
- A chaos test (random backend and Postgres failures under load) shows INV-1, INV-4, INV-6, and INV-8 still hold.
- Optional: with a real vLLM instance (if hardware is available), the demo works the same way.

---

## 16. Rules for Claude Code

### 16.1 Working method

1. Work on **one phase** at a time. Name the phase at the start of each session.
2. Before you write code for a phase, write a short plan: files, tables, tests, and open questions. Wait for approval if the plan changes the design.
3. Write the **tests first** for `limiter`, `sched`, and `replay`.
4. Make small commits. Put requirement IDs in commit messages, for example `feat(limiter): reserve and settle (FR-TOK-02, FR-TOK-03)`.
5. After each phase, run all acceptance checks and show the results.
6. Record every measured number in `docs/benchmarks.md` with the date and the command used.

### 16.2 Hard rules

- `internal/sched`, `internal/limiter` and `internal/backendmodel` stay **pure**: no I/O, no `time.Now()`, no global state, no unsorted map iteration, no unseeded randomness.
- Never buffer a whole streaming response in memory.
- Never put prompt or completion text in logs or metrics labels.
- Never use `float32` or `float64` for money. Use integer pico-USD (MR-1).
- Every channel and queue has a **bound**. Every goroutine has an owner and a stop path (use `context`).
- Always run tests with `-race`.
- The simulator uses the **same scheduler package** as production. Do not write a second scheduler.
- Do not add Redis, Kafka, Kubernetes, or a service mesh without a benchmark and an ADR.
- If a requirement is unclear, ask. Do not guess.

### 16.3 Definition of done (for any task)

- Code compiles. Lint passes. Tests pass with `-race`.
- New behavior has tests, and property tests where the rule is an invariant.
- The related requirement IDs are cited.
- Metrics exist for any new queue, limit, or decision.
- Docs are updated (README or ADR) when behavior or design changes.

### 16.4 Suggested first prompt for Claude Code

> Read `docs/requirements.md` fully. Then start **Phase 0**. First, write your plan (files, tables, tests, open questions). Do not write code until I approve the plan. Follow section 16 strictly.

Also create a short `CLAUDE.md` in the repo root: "The source of truth is `docs/requirements.md`. Follow section 16. Work one phase at a time. Keep `internal/sched` and `internal/limiter` pure."

---

## 17. Risks and open questions

| # | Item | Note |
|---|---|---|
| R-1 | **Multi-instance quotas.** The token bucket lives in one process. With many gateway instances, each has its own bucket. | v1: single instance, or split quota by instance count. Later: Redis or consistent hash by tenant. Decide with a benchmark and an ADR. |
| R-2 | **Prompt token estimation error** changes the reservation size. | Settlement fixes the bucket afterward. Track the error metric. Calibrate the tokenizer per model family. |
| R-3 | **Fidelity of the backend latency model.** A simple model can mislead. | FR-TRC-11 shows a fidelity check. Show the warning in the UI. Keep the live replay mode as a fallback. |
| R-4 | **Backend metrics differ** between vLLM versions and other servers. | Keep a small adapter per backend kind. Fall back to in-flight count. |
| R-5 | **Ledger loss window** between buffer and Postgres. | Phase 7 adds a local spool. Document the window until then. |
| R-6 | **Streaming and retries.** After the first token, a retry is not safe. | Enforced by INV-10. The client sees a stream error. |
| R-7 | **Content capture** raises privacy risk. | Off by default. Opt-in per tenant. Add retention limits when enabled. |
| Q-1 | Is the first real backend vLLM on a GPU, or only mock plus a small CPU model? | The plan works with the mock only. Decide before the optional real-backend test in Phase 7. |
| Q-2 | Should `high` priority tenants be able to preempt running requests? | Not in v1. Revisit later. |
| Q-3 | Should quotas support separate input and output token limits? | v1: one combined limit. Revisit later. |

---

## 18. Optional extensions

After Phase 7, choose any of these:

- **Billing export.** Send each completed request as a usage event to the **usage metering and billing engine** (separate project). This gives a full chain: LLM traffic → gateway → metering → rating → invoice.
- **Pressure-aware autoscaling hints.** Publish a metric that a scaler (KEDA or a script) can use.
- **Per-tenant model allow-lists with budgets** (hard monthly spend caps).
- **Request hedging** for tail latency (send a second request after a delay, cancel the loser). Needs a careful cost analysis.
- **Prefix-affinity routing.** Send requests with the same prompt prefix to the same backend to improve KV-cache reuse.
- **Real GPU test** with vLLM and a published before-and-after report.

---

## 19. Decision log

D-1 to D-8 were made on 2026-10-22 to close gaps found in v1.0. Later entries record each phase plan's approved answers (D-11 on 2026-10-25) and approved changes found while building a phase (D-12 on 2026-10-26). Each one is already applied in the sections listed.

| ID | Gap | Decision | Applied in |
|---|---|---|---|
| D-1 | The request state diagram had no path for `queue_full`, `no_backend`, invalid requests, cancellation before the first token, or a failure before the first token with no retry left. | Added `Rejected_Invalid`, `Rejected_Capacity` and a final `Failed` (502). `Cancelled` can be reached from Queued, Running and Streaming. A retry goes to the front of its tenant's queue, keeps its reservation, costs 0 in DRR, and keeps its original arrival time for `queue_timeout`. | 5.4, FR-SCH-11 |
| D-2 | The DRR flowchart could loop forever and cost O(cost ÷ quantum) per decision. | Only eligible tenants take part, and blocked tenants get no quantum. Top-up adds k rounds at once. The quantum is a snapshot setting (default 4,096 tokens per unit of weight; D-12 lowers it to 256). | FR-SCH-02, 7.5 flowchart, 9.1 |
| D-3 | Priority is per tenant, but aging is per request. | One FIFO queue and one deficit per tenant. The tenant joins the DRR ring of its head request's effective class. Classes are strict priority. Shedding uses the effective class. (D-12: aging counts only while the tenant goes unserved.) | FR-SCH-03, 9.3, 10 |
| D-4 | The pool had to be known before dispatch, and the failover scope was undefined. | The route hash picks the pool at admission. There is one queue per (tenant, pool), with DRR per pool. Retries stay in the pool. Only `primary_failover` routes fall back to the next pool. | 5.3, FR-SCH-01, FR-SCH-04, FR-RTE-02, FR-RTE-05 |
| D-5 | Auth failures have no tenant, and the source of `request_id` was unclear. | The gateway generates a UUIDv7 `request_id`. Idempotency guards against batch-writer retries and spool replay. A client's `X-Request-Id` is stored as `client_request_id`. Auth failures go to metrics and logs only. | 6 (ER), FR-LED-01, FR-LED-02, Phase 2 |
| D-6 | The demo baseline needs FIFO, but no requirement defined it. | `scheduler.policy` (`drr` or `fifo`) is a snapshot setting. Null quota fields mean unlimited. | FR-SCH-12, FR-QUO-09, 9.5, Phase 6 |
| D-7 | Nano-USD per token cannot hold prices like $0.0375 per 1M tokens. | Pico-USD for prices and costs. Totals are summed in Postgres `numeric`. | 6 (ER), 6.1, Phase 2, 16.2 |
| D-8 | `-race` needs cgo and `gcc` on Windows. | Develop on native Windows with MinGW-w64 `gcc` and Docker Desktop. Linux CI is the final authority. | 14.1 |
| D-9 | Phase 0 plan (`docs/plans/phase-0.md`) added packages to the layout. | Approved: `internal/backendmodel` (pure, shared by the mock and replay), `internal/mockbackend`, `internal/archtest`, `internal/smoketest`, `deploy/`, `docs/plans/`. Bootstrap config lives in `internal/platform/config`, apart from the policy snapshots in `internal/config`. | 14.2, 16.2 |
| D-10 | Phase 2 plan (`docs/plans/phase-2.md`, P2-Q1 to P2-Q8). | Tenants, aliases and prices live in plain tables loaded into a 2 s directory snapshot until Phase 4 config versions; keys stay outside versions. Tokens are estimated with chars ÷ k per alias. A nearly full ledger buffer sheds new requests with 503 `ledger_backpressure`; rows are never dropped. The admin key is configured by its SHA-256. An unpriced alias records NULL cost. `request_record` has `PRIMARY KEY (tenant_id, request_id)`, no `id`, `backend` as text, plus `usage_estimated`, `status_code` and `error_code`. `/readyz` waits for the first directory load. See ADR-0005. | 5.4, 6 (ER), FR-LED-01 to 04 |
| D-11 | Phase 3 plan (`docs/plans/phase-3.md`, P3-Q1 to P3-Q7). | `sched.State` owns the buckets, so admission, dispatch and settlement are one event sequence. A new `internal/admission` package runs it in one goroutine. A reservation caps `max_tokens` at the tenant's `max_tokens_limit` without changing the body. Scheduler settings are environment variables until Phase 4. The daily cap lives in memory, seeded from the ledger at startup. Buckets are per process (R-1). Retry placement waits for Phase 4's failover. Quotas live in a `quota_policy` table. The edge's in-flight gauge becomes `flowgate_http_inflight`, leaving `flowgate_inflight{pool}` to the scheduler. See ADR-0006. | 14.2 |
| D-12 | The Phase 3 live fairness benchmark: under a flood, a quiet tenant's TTFT stayed at 10.3 s p50 with DRR (18.8 s with FIFO). Aging lifted the flood's backlog above the quiet tenant's new requests of the same class, and a 4,096-token quantum let the flood take 26 slots in a row. | Aging counts only while a tenant goes unserved: from the latest of the request's arrival, its tenant's last dispatch in the pool, and the last time the tenant came back under `max_concurrent`. The default quantum is 256 tokens. See ADR-0006 and `docs/benchmarks.md`. | FR-SCH-02, FR-SCH-03, 9.1, 9.3 |
