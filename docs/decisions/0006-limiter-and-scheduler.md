# ADR-0006: Token limiter and scheduler

**Status:** accepted, 2026-10-26 (Phase 3)
**Requirements:** FR-TOK-02 to 04; FR-QUO-01 to 09; FR-SCH-01 to 10, 12; INV-1 to 8; NFR-09, NFR-13; spec decisions D-11 and D-12

## Context

From Phase 3 on, a request must pass its tenant's quotas and wait for its turn before it reaches a backend.

- **Deterministic:** the same events must give the same decisions, so Phase 5 replay can run the real scheduler on a virtual clock (FR-SCH-07, 08).
- **One goroutine** owns the scheduler (FR-SCH-09).
- **Bounded memory:** queues and buffers have limits (NFR-09).
- **No config versions yet:** they arrive in Phase 4, so settings need a home until then.
- **One instance** in v1.

## Decision

1. **One pure state machine (P3-Q1).** `sched.State` owns every tenant's token bucket, daily counter, queues and running counts. `Step(now, event)` returns actions, so admission, dispatch and settlement are one ordered sequence of events. There are no locks, and the order of events alone decides every outcome (INV-7). `internal/limiter` is a pure package that `sched` uses. `internal/archtest` keeps both pure.
2. **Fixed-point integers.** A bucket's level is kept in units of 1/60,000 of a token, so a refill of `tokens_per_minute` tokens per minute is exactly that many units per millisecond. Every result is an exact integer, on any CPU.
   - **Retry-After** is `⌈(reservation − level) ÷ tpm⌉` ms, rounded up to whole seconds.
   - **A reservation above the bucket's capacity** gets a permanent 429 `request_exceeds_quota_capacity`, with no `Retry-After` (FR-QUO-08).
   - **Null `tokens_per_minute` and `burst_tokens`** mean unlimited (FR-QUO-09).
   - **A policy change** keeps the level, clamped to the new capacity (FR-QUO-05).
3. **Admission order: quota before capacity (FR-QUO-07).** Too large, then the daily cap, then the bucket, then the tenant's queue depth, then enqueue. Each refusal gives back what the earlier checks reserved. Quota refusals are 429 (`type: rate_limit_error`); capacity refusals are 503. A request over `max_concurrent` waits instead of getting a 429 (FR-QUO-03).
4. **Weighted DRR per pool.**
   - **Queues:** one per (tenant, pool), with one deficit each.
   - **Classes:** strict priority between them, with DRR inside each class over eligible tenants in sorted ID order.
   - **Top-up:** only eligible tenants take part. The top-up adds k rounds at once (spec 9.1), and a test checks that it matches the round-by-round algorithm on 20 random workloads.
   - **Quantum: 256 tokens per unit of weight (D-12).** A tenant keeps its turn while its deficit covers its head request, so with a full pool it takes a quantum's worth of slots in a row. The spec's 4,096 let a flood of 154-token requests take 26 slots before a quiet tenant got one. Thanks to the arithmetic top-up, a small quantum costs nothing extra.
   - **Aging counts only while a tenant goes unserved (D-12).** A request moves up one class per `aging_after`, at most to `high`. Its wait counts from the latest of its arrival, its tenant's last dispatch in the pool, and the last time the tenant came back under `max_concurrent`. Counting from arrival alone, as spec 9.3 first said, lifted a flood's backlog above a quiet tenant's new requests once the backlog was older than `aging_after`, so strict priority undid DRR. A starved tenant still climbs from `low` to `high`.
   - **Baseline:** the `fifo` policy serves in arrival order (FR-SCH-12).
5. **The admission loop (P3-Q2).** `internal/admission` is the impure side.
   - **Events:** one goroutine owns `sched.State` and takes events from a bounded channel (4,096 by default). Senders wait when it is full.
   - **Admit** sends `Submit` and waits for that request's one action. If the client leaves first, it sends `Cancel`: a queued request gets its whole reservation back, and a dispatched one ends with no tokens.
   - **Ticks:** a timer sends a `Tick` at the scheduler's next queue timeout or aging step.
   - **Clock:** Unix milliseconds, taken from the wall clock at start plus the monotonic time since, so it never goes backward.
   - **Gauges** are read inside the loop at scrape time, so they cost nothing per event.
6. **Reservation (FR-TOK-02, P3-Q3).** A request reserves its prompt estimate plus its effective max tokens: `max_completion_tokens`, else `max_tokens`, else the tenant's `default_max_tokens`, capped at `max_tokens_limit`. The body is not changed (FR-EDG-13). A longer completion settles as debt (FR-TOK-03). Reservations are capped at 10¹² + 1 tokens, which is still too large for any bucket and far from overflow.
7. **Settlement equals the ledger (INV-8).** When a dispatched request ends, `Done` carries its ledger row's tokens, with NULL counted as 0. A refused or cancelled-while-queued request never reached a backend: its reservation is released, and its row has no tokens. `flowgate_settled_tokens_total{tenant}` therefore equals the ledger's tokens per tenant, which T3-16 checks under a mixed load.
8. **The daily cap (FR-QUO-04, P3-Q5)** is kept in memory per UTC day. Before the gateway serves its first directory snapshot, it seeds each tenant's usage for the day from the ledger, so a restart cannot reset the cap. `Loader.OnLoad` runs before each snapshot is swapped in, so a quota change reaches the scheduler before any request sees it.
9. **Settings from the environment until Phase 4 (P3-Q4).** `FLOWGATE_SCHED_POLICY` (`drr`), `FLOWGATE_SCHED_QUANTUM` (256), `FLOWGATE_SCHED_AGING_AFTER` (10 s), `FLOWGATE_POOL_MAX_INFLIGHT` (512) and `FLOWGATE_ADMISSION_BUFFER` (4,096). Per-tenant quotas live in `quota_policy`, with `GET` and `PUT /admin/v1/tenants/{id}/quota`.
10. **Buckets are per process (P3-Q6).** A restart refills them, and several instances would each enforce the full quota (risk R-1). v1 runs one instance; an R-1 ADR comes before scaling out.
11. **Retry placement (FR-SCH-11) waits for Phase 4's failover (P3-Q7).** There is nothing to retry before it. The state is ready for it: a front-of-queue insert with cost 0 that keeps the original arrival time.
12. **Metrics:** `flowgate_queue_depth{tenant}`, `flowgate_bucket_level{tenant}`, `flowgate_inflight{pool}`, `flowgate_queue_wait_seconds`, `flowgate_shed_total{reason}`, `flowgate_quota_rejections_total{tenant,code}`, `flowgate_settled_tokens_total{tenant}` and `flowgate_admission_backlog`. The edge's own in-flight gauge, which also counts queued requests, is renamed `flowgate_http_inflight`, because the spec gives `flowgate_inflight{pool}` to the scheduler.

## Consequences

- **Overhead:** the scheduler adds about 0.004 ms at proxy-overhead p50 (100 streams, A/B against the Phase 2 gateway). At p99 the difference is below the Windows clock's resolution, and NFR-01 and NFR-04 still hold (`docs/benchmarks.md`).
- **Fairness:** under a 200-stream flood on a 20-slot pool, a quiet tenant's TTFT is 192 ms p50 and 537 ms p99 with DRR, against 18.6 s p50 with fifo and 51 ms p50 alone. On the virtual clock (T3-12), B's p99 wait is 1.2 s with DRR and 249 s with fifo, with aging on or off.
- **A restart lets each tenant burst once more,** because buckets start full. Daily caps are not affected.
- **A queued request holds its HTTP connection and goroutine.** That is bounded by each tenant's `max_queue_depth` and `queue_timeout_ms`, which are always set.
- **Quota changes apply to the next request.** Running requests are not touched. Waiting ones keep the reservation they already took, and are scheduled under the new weights, concurrency limits and queue timeout (T3-13).
- **Scheduler settings need a restart** until Phase 4.
- **Timing below a millisecond:** queue timeouts and aging steps are whole milliseconds. On Windows, Go's clock steps every 0.4 to 0.5 ms (`docs/benchmarks.md`), so sub-millisecond measurements there are rough.
- **A refused request's ledger row names no backend,** since it never reached one.
