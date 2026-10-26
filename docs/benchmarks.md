# Benchmarks

Every measured number goes here, with its date, machine and command (spec 16.1). The targets are in spec section 13. A missed target is recorded with the real number and the reason.

## Phase 0

### Mock backend decode rate (T0-10)

**Setup:** 100 tokens at `decode_tps = 100`, no time to first token. That should be 99 gaps of 10 ms, so 990 ms from the first token to the last. The pass bound is ±10%.

**Command:**

```bash
go test -count=3 -run TestRealTimeRate -v ./internal/mockbackend
```

| Date | Machine | First to last | Gap p50 | Largest gap |
|---|---|---|---|---|
| 2026-10-22 | Windows 11, Go 1.26.2, native | 990.1 ms | 10.02 ms | 10.80 ms |
| 2026-10-22 | Windows 11, Go 1.26.2, native | 990.4 ms | 9.94 ms | 51.80 ms |
| 2026-10-22 | Windows 11, Go 1.26.2, native | 989.9 ms | 10.03 ms | 14.83 ms |
| 2026-10-22 | Windows 11, Go 1.26.2, native | 990.1 ms | 10.04 ms | 11.61 ms |
| 2026-10-22 | `golang:1.26.2` Linux container on Docker Desktop | 991.2 ms | 9.95 ms | 11.16 ms |

With 99 gaps, p99 is the largest gap.

**Single late tokens don't shift the stream.** One Windows run had one 51.8 ms stall, but the total stayed within 0.5 ms. The engine schedules tokens at absolute virtual times, so a late timer is followed by tokens that catch up.

### Client disconnect (T0-09)

**Result:** after the client cancels, the mock's handler ends and frees its decode slot within the asserted 100 ms (NFR-05 groundwork for Phase 1). The waiting request then takes the slot. This passed on every run, 4 of 4 on Windows and on Linux. The test asserts the bound but does not record the exact time; Phase 1 measures the gateway's cancellation time precisely.

**Command:**

```bash
go test -count=3 -run TestClientDisconnectFreesTheSlot -v ./internal/mockbackend
```

## Phase 1

### Proxy overhead and chunk forwarding (NFR-01, NFR-04)

**Machine:** Intel Core i5-1135G7 (4 cores, 8 threads), 16 GB, Windows 11, Go 1.26.2, commit `75f4308`. The mock, gateway and loadgen all ran natively on this one machine, sharing its 4 cores.

**Mock settings:** it never queues: `max_concurrent_decodes` 2,000 and slowdown 0. Its time to first token is 50 ms, and it decodes 50 tokens at 50 tok/s.

**Load:** loadgen ramps up over 2 s, warms up for 5 s (not recorded), then measures for 60 s. Each run goes once directly to the mock and once through the gateway.

**Two measures of overhead:**
- **Gateway-side**, the direct measure. `flowgate_proxy_overhead_seconds` is, per request, the gateway's time to first token minus the backend's. `flowgate_chunk_forward_seconds` is, per chunk, the time from reading a backend event to flushing it to the client. loadgen diffs both histograms across the run (`-scrape`), so these counts include the warm-up.
- **Client-side.** loadgen's TTFT and gaps, direct versus through the gateway. Note that a difference of p99s is not the p99 of the per-request differences.

**Gateway-side results:**

| Streams | Proxy overhead p50 | Proxy overhead p99 | Chunk forward p50 | Chunk forward p99 |
|---|---|---|---|---|
| 100 | 0.057 ms | **0.74 ms** | 0.005 ms | **0.81 ms** |
| 1,000 | 0.054 ms | **1.48 ms** | 0.005 ms | **1.96 ms** |

**Client-side results** (ms; 60 s measured, 0 errors in every run):

| Streams | Path | Requests | TTFT p50 | TTFT p99 | Gap p50 | Gap p99 |
|---|---|---|---|---|---|---|
| 100 | direct | 5,818 | 50.5 | 58.1 | 20.0 | 22.9 |
| 100 | gateway | 5,814 | 50.9 | 63.2 | 20.0 | 25.8 |
| 1,000 | direct | 56,169 | 57.9 | 337.3 | 19.9 | 67.7 |
| 1,000 | gateway | 53,932 | 84.8 | 534.5 | 18.9 | 110.3 |

**Against the targets:**

| Target | Result |
|---|---|
| NFR-01: under 5 ms added to TTFT at p99, 1,000 streams | **Met** by the gateway-side measure: 1.48 ms. At 100 streams the client-side difference agrees (p50 +0.4 ms). At 1,000 streams the client-side difference (p99 +197 ms) cannot be read as gateway overhead; see below. |
| NFR-04: under 1 ms added between chunks at p99 | **Met at 100 streams** (0.81 ms). **Not met at 1,000** (1.96 ms). |
| NFR-05: upstream cancelled within 100 ms of a client disconnect | **Met**: 1.1 to 1.6 ms in T1-05. |

**Why the 1,000-stream numbers are not clean:**

- **The machine is saturated.** 1,000 streams is about 46,000 SSE chunks per second through three processes on 4 cores.
- **The mock slows down.** With the gateway in the path, the backend's own time to first token, as the gateway saw it (`flowgate_upstream_ttft_seconds`), was already p50 69.4 ms and p99 416 ms. Called directly, it was 57.9 ms and 337 ms.
- **The gateway itself adds little.** Its own time to first token was within 0.1 ms of that at p50.
- **So the client-side gap is mostly contention.** It comes from the extra process competing for the same cores, not from the gateway's work.
- **The chunk-forward miss** is the same contention: between reading a chunk and writing it, the gateway's goroutine waits for a core.
- **One caveat on the gateway-side measure:** it starts when the gateway reads the backend's bytes. Time those bytes wait in the socket while the gateway has no core shows up as backend time, so under saturation this measure undercounts.

**Next step:** Phase 7 reruns this with the gateway on its own machine, or at least pinned to its own cores, for a clean 1,000-stream number.

**Two problems the first attempt found:**
- **The gateway opened a new backend connection for most requests.** It stopped reading at `[DONE]`, before the chunked terminator arrived. That is fixed (commit `8619603`), with a regression test that counts backend connections.
- **1,000 simultaneous connects overflowed the listen backlog**, which is about 200 on Windows client editions. That gave thousands of "connection refused" errors and inflated tails. loadgen now ramps up and backs off after errors.

**Commands** (bash, from the repo root):

```bash
go build -o bin/ ./cmd/flowgate ./cmd/mockbackend ./cmd/loadgen
```

```bash
MOCK_LISTEN_ADDR=127.0.0.1:19000 MOCK_MODELS=model-v1 MOCK_MAX_CONCURRENT_DECODES=2000 MOCK_SLOWDOWN_PERMILLE=0 MOCK_TTFT_BASE_MS=50 MOCK_TTFT_PER_PROMPT_TOKEN_US=0 MOCK_DECODE_TPS=50 MOCK_KV_CAPACITY_TOKENS=10000000 MOCK_LOG_LEVEL=warn bin/mockbackend
```

```bash
FLOWGATE_LISTEN_ADDR=127.0.0.1:18080 FLOWGATE_BACKEND_URL=http://127.0.0.1:19000 FLOWGATE_MODEL_ALIASES=chat-large=model-v1 bin/flowgate serve > gateway.log
```

```bash
bin/loadgen -url http://127.0.0.1:19000 -model model-v1 -concurrency 1000 -duration 60s -completion-tokens 50
```

```bash
bin/loadgen -url http://127.0.0.1:18080 -model chat-large -concurrency 1000 -duration 60s -completion-tokens 50 -scrape http://127.0.0.1:18080/metrics
```

### Client disconnect through the gateway (T1-05, NFR-05)

**Result:** the mock's open-request count drops **1.1 to 1.6 ms** after the client leaves the gateway. The limit is 100 ms. This holds mid-stream, while the request waits for a decode slot, and for a non-stream request.

**Command:**

```bash
go test -count=1 -run TestClientDisconnectCancelsUpstream -v ./internal/edge
```

## Phase 2

### Ledger loss on a hard kill (T2-16)

**Setup:** the real gateway binary runs against Postgres (testcontainers) and an in-process mock (5 tokens at 1,000 tok/s). Workers stream requests for 3 s plus a random 0 to 1 s, so the kill lands at any point of the flush cycle. Then the process is killed with no graceful shutdown. Each request the client saw complete (`[DONE]`) is looked up in `request_record`.

**Settings:** `FLOWGATE_LEDGER_FLUSH_EVERY` is 1 s and the batch is 500 rows (the defaults).

| Date | Workers | Completed | Rows written | Lost | Oldest lost request finished before the kill |
|---|---|---|---|---|---|
| 2026-10-22 | 1 | 679 | 506 | 173 (25.5%) | **1.027 s** |
| 2026-10-22 | 1 | 590 | 471 | 119 (20.2%) | 714 ms |
| 2026-10-22 | 1 | 514 | 456 | 58 (11.3%) | 363 ms |
| 2026-10-22 | 1 | 534 | 481 | 53 (9.9%) | 310 ms |
| 2026-10-22 | 16 | 8,959 | 8,673 | 286 (3.2%) | 113 ms |
| 2026-10-22 | 16 | 9,284 | 8,883 | 401 (4.3%) | 149 ms |
| 2026-10-22 | 16 | 7,290 | 7,103 | 187 (2.6%) | 70 ms |
| 2026-10-26 (Phase 3 gateway) | 16 | 8,601 | 8,367 | 234 (2.7%) | 89 ms |

**The documented loss window:** a hard kill loses the rows of requests that finished in the last flush interval: **at most 1 s plus one insert** (1.027 s measured). Under load the window is shorter, because 500-row batches fill before the 1 s timer fires; at about 2,500 requests/s that's 70 to 150 ms. A graceful stop (SIGTERM) loses nothing; that variant runs in CI on Linux. Phase 7 closes the window with the local spool (FR-LED-05).

**Command** (Docker needed; `CRASH_WORKERS` sets the load):

```bash
CRASH_WORKERS=1 go test -tags crash -count=1 -v -run TestKillLosesOnlyTheFlushWindow ./internal/crashtest
```

### Key revocation (T2-03, FR-TEN-02)

**Result:** a key revoked straight in Postgres stopped working **1.99 s** later, with the default 2 s directory reload. The limit is 5 s. A revocation through the admin API applies at once on the instance that served it, because admin writes reload the directory.

**Command:**

```bash
go test -count=1 -run TestRevocationReachesTheLoader -v ./internal/tenant
```

### Overhead with auth and the ledger (NFR-01, NFR-04)

**Setup:** the Phase 1 setup at 100 streams (mock with 50 ms to first token and 50 tok/s, 60 s measured). The Phase 2 gateway (commit `2eb1ff1`) authenticates, writes ledger rows to the Compose Postgres, and computes cost. To separate the gateway's cost from machine noise, the Phase 1 gateway (`df433aa`) ran under the same conditions, alternating with Phase 2. Docker Desktop with Postgres was running for all four runs.

| Run | Gateway | TTFT p50 | TTFT p99 | Overhead p50 | Overhead p99 | Chunk forward p99 |
|---|---|---|---|---|---|---|
| 1 | Phase 1 | 51.3 ms | 60.8 ms | 0.065 ms | 1.21 ms | 0.92 ms |
| 1 | Phase 2 | 51.3 ms | 58.0 ms | 0.068 ms | 1.29 ms | 0.92 ms |
| 2 | Phase 1 | 51.3 ms | 56.2 ms | 0.067 ms | 1.23 ms | 0.93 ms |
| 2 | Phase 2 | 51.5 ms | 95.7 ms | 0.064 ms | 1.26 ms | 0.94 ms |

**Reading the results:**

- **Phase 2 adds about 0.05 ms at overhead p99.** NFR-01 (under 5 ms) and NFR-04 (under 1 ms) still hold at 100 streams.
- **The client-side TTFT p99 is noise.** It moves between 56 and 96 ms for the same binary, so it can't be attributed.
- **These runs are noisier than Phase 1's.** Gateway-side numbers are higher than in the Phase 1 section (0.74 ms overhead p99) because Docker Desktop shares the 4 cores.
- **Ledger load:** 6,215 rows were written in 65 flushes, 23 ms each on average, with no flush errors and no waits for buffer room.

**Commands:** as in Phase 1, with `-api-key <tenant key>` on the gateway run. Each gateway run has its own tenant, created through the admin API.

## Phase 3

### Clock resolution on the dev machine (affects NFR-01 and NFR-04 above)

**Result:** on the Phase 1 machine, Go's `time.Now` moves in steps of **0.37 to 0.50 ms** (five runs of `clockStep` in `internal/edge`, 2026-10-25). On Linux in Docker the step is under a microsecond. The Windows step is the system timer tick, which depends on what other programs ask for (0.5 to 15.6 ms).

**What it means:**
- **Sub-millisecond numbers measured on Windows are rounded to ticks.** A chunk forward that spans two ticks reads as about 1 ms whatever it really took. The Phase 1 and 2 p99s for chunk forwarding (0.81 to 0.94 ms) and proxy overhead (0.74 to 1.29 ms) are within a tick or two of the true value. They show the gateway is near the targets, not by how much.
- **`TestNoBuffering`'s 1 ms check failed here** in at least 5 of 30 runs, in each of two batches (95 to 98% of chunks read as at most 1 ms, against 99%), with no code change. It now skips itself when the clock steps by more than 50 µs, and Linux CI enforces it: 20 of 20 runs passed with `-race` in `golang:1.26.2`.
- **Phase 7** reruns the overhead benchmarks on Linux for exact numbers.

### Overhead with the scheduler (NFR-01, NFR-04)

**Setup:** the Phase 2 setup at 100 streams (mock with 50 ms to first token and 50 tok/s, 50 tokens, 60 s measured), 2026-10-25. The Phase 3 gateway (`cf3c0f2`) admits every request through the scheduler: a round trip to the admission loop's goroutine before the backend call, and a `Done` after it. Its settings were the defaults (512 pool slots, so nothing waited, and no token limits). It alternated with the Phase 2 gateway (`2b00e87`) under the same conditions, with Docker Desktop and Postgres running.

| Run | Gateway | TTFT p50 | TTFT p99 | Overhead p50 | Overhead p99 | Chunk forward p99 |
|---|---|---|---|---|---|---|
| 1 (disturbed) | Phase 2 | 52.6 ms | 88.2 ms | 0.057 ms | 1.32 ms | 0.99 ms |
| 1 (disturbed) | Phase 3 | 51.7 ms | 96.7 ms | 0.061 ms | 1.66 ms | 0.95 ms |
| 2 | Phase 2 | 51.0 ms | 67.5 ms | 0.056 ms | 0.74 ms | 0.79 ms |
| 2 | Phase 3 | 50.9 ms | 54.6 ms | 0.061 ms | 0.75 ms | 0.69 ms |
| 3 | Phase 2 | 51.1 ms | 98.8 ms | 0.056 ms | 0.75 ms | 0.85 ms |
| 3 | Phase 3 | 51.0 ms | 85.0 ms | 0.059 ms | 0.95 ms | 0.83 ms |

**Reading the results:**

- **Run 1 doesn't count.** A Go build ran on the same cores during it. Runs 2 and 3 had nothing else running.
- **The scheduler adds about 0.004 ms at overhead p50** (0.056 ms to 0.059 to 0.061 ms, in every pair).
- **At p99, the difference is below what this machine can measure.** Runs 2 and 3 give 0.74 and 0.75 ms for Phase 2, and 0.75 and 0.95 ms for Phase 3. They're within a tick or two of the 0.37 to 0.50 ms clock step above. NFR-01 (under 5 ms) and NFR-04 (chunk forward p99 under 1 ms) still hold.
- **Every request went through the scheduler:** `flowgate_queue_wait_seconds_count` was 6,249 in run 3, the same as the overhead histogram's count, including warm-up. `flowgate_admission_backlog` and `flowgate_inflight{pool="static"}` were 0 afterward.
- **The client-side TTFT p99 is noise,** as in Phase 2: it moves between 55 and 99 ms.

**Commands:** as in Phase 2, run by a script that starts each gateway with `FLOWGATE_LISTEN_ADDR=127.0.0.1:18080`, makes a tenant and key through the admin API, then runs:

```bash
loadgen -url http://127.0.0.1:18080 -api-key <key> -concurrency 100 -duration 60s -completion-tokens 50 -scrape http://127.0.0.1:18080/metrics -json
```

### Fairness on a virtual clock (T3-12)

**Setup:** `TestFairness` in `internal/sched`, 2026-10-26. Tenant A sends 1,000 requests at once, each taking 2 s. Tenant B sends 10 requests of 50 tokens, one every 10 s from t = 1 s, each taking 0.2 s. The pool runs 8 at a time. Both tenants have weight 1 and class `normal`. The bound for DRR is one of A's service times (2 s): a slot frees within that time, and B should win it.

| Case | A's requests | Quantum | Aging | B's p99 wait, fifo | B's p99 wait, drr |
|---|---|---|---|---|---|
| Large requests | 8,000 tokens | 256 | off | 249,000 ms | **1,200 ms** |
| Large requests, aging on | 8,000 tokens | 256 | 10 s | 249,000 ms | **1,200 ms** |
| Small requests | 150 tokens | 256 | off | 249,000 ms | **1,200 ms** |
| Small requests, old quantum | 150 tokens | 4,096 | off | 249,000 ms | 5,400 ms |

A's p99 wait is 246,000 ms under fifo and 246,200 ms under drr in every case. A's backlog takes as long either way; DRR changes only who waits.

**Before D-12,** two cases broke the bound:
- **With aging on, B's p99 was 11,200 ms.** Aging counted from each request's arrival, so after 10 s A's backlog was `high` and B's new requests were still `normal`. Now a tenant ages only while it goes unserved, and A is served every 2 s.
- **With the old quantum of 4,096, B's p99 is 5,400 ms.** A keeps its turn while its deficit covers a request, so it takes 27 of its 150-token requests in a row, more than 3 rounds of 8 slots. With 256, A's turn is 1 or 2 requests.

**Command:** `go test -race -count=1 -run TestFairness -v ./internal/sched`

### Live fairness: a noisy neighbor (FR-SCH-02, FR-SCH-03, D-12)

**Setup:** the Phase 1 machine, 2026-10-25 and 26. The mock's time to first token is 50 ms and it decodes at 50 tok/s, as above. The gateway has 20 pool slots (`FLOWGATE_POOL_MAX_INFLIGHT=20`), and its other settings are the defaults. Two tenants with default quotas (weight 1, class `normal`, no token limits, 30 s queue timeout) run at once, each with its own loadgen: 10 s warm-up, then 90 s measured.
- **Flood:** 200 streams of 100 tokens. Each reserves 154 tokens and takes about 2 s, so the pool serves about 10 requests a second and the flood keeps about 180 queued.
- **Light:** 4 streams of 10 tokens. Each reserves 64 tokens.
- **Idle:** the light tenant alone, for 60 s.

| Gateway | Policy | Light TTFT p50 | Light TTFT p90 | Light TTFT p99 | Light requests | Flood TTFT p50 | Flood requests |
|---|---|---|---|---|---|---|---|
| `cf3c0f2` | fifo | 18,784 ms | 19,877 ms | 20,006 ms | 19 | 18,359 ms | 895 |
| `cf3c0f2` | drr | 10,276 ms | 11,398 ms | 11,542 ms | 37 | 18,377 ms | 887 |
| `cf3c0f2` | drr, aging off | 2,162 ms | 3,416 ms | 3,569 ms | 143 | 18,647 ms | 876 |
| D-12 | fifo | 18,591 ms | 19,686 ms | 19,798 ms | 19 | 18,395 ms | 895 |
| D-12 | drr | **192 ms** | **305 ms** | **537 ms** | 922 | 21,241 ms | 779 |
| D-12 | light alone | 51 ms | 53 ms | 78 ms | 1,031 | | |

**Reading the results:**

- **Before D-12, DRR was only half a fix** (10.3 s p50 against 18.8 s with fifo). Two things held the light tenant back:
  - **Aging** counted from each request's arrival. The flood's backlog waits about 18 s, so after 10 s its requests were `high` and the light tenant's new ones were still `normal`. The light tenant then waited until its own requests had aged too. With aging off, the light p50 fell to 2.2 s.
  - **The quantum of 4,096** let the flood take 26 slots in a row (4,096 ÷ 154) while it kept its turn. Slots free about every 0.1 s, so that is 2 to 3 s, which matches the 2.2 s p50 and 3.6 s p99 with aging off.
- **With D-12, the light tenant waits for about one free slot:** 192 ms p50 against 51 ms alone. It can't go lower while the pool is full, because a slot has to free first. It completed 922 requests, against 1,031 alone.
- **The flood pays for it.** Its TTFT rose from 18.4 to 21.2 s, and it completed 779 requests instead of 895, because the light tenant now gets its share of the slots.
- **fifo is the same before and after** (18.6 to 18.8 s p50), as it should be: it ignores classes and the quantum.
- **D-12's gateway** was built from the D-12 change before its last edit, which matters only for a tenant above a lowered `max_concurrent`. None was here.

**Commands:** a script starts the mock with `MOCK_MAX_CONCURRENT_DECODES=2000 MOCK_TTFT_BASE_MS=50 MOCK_TTFT_PER_PROMPT_TOKEN_US=0 MOCK_DECODE_TPS=50`, then for each policy starts the gateway with `FLOWGATE_SCHED_POLICY=<policy> FLOWGATE_POOL_MAX_INFLIGHT=20` (plus `FLOWGATE_SCHED_AGING_AFTER=0` for "aging off"), makes the two tenants and keys through the admin API, and runs both at once:

```bash
loadgen -url http://127.0.0.1:18080 -api-key <flood key> -concurrency 200 -duration 90s -warmup 10s -completion-tokens 100 -json
```

```bash
loadgen -url http://127.0.0.1:18080 -api-key <light key> -concurrency 4 -duration 90s -warmup 10s -completion-tokens 10 -json
```
