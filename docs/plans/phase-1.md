# Phase 1 plan — Passthrough streaming proxy

**Status:** approved 2026-10-22, with the recommended answers to P1-Q1 to P1-Q7 · against spec v1.1
Items marked **(+)** go beyond the Phase 1 build list in spec section 15 (approved under P1-Q5 and P1-Q6).

---

## 1. Scope

From spec section 15, Phase 1 builds:

- `POST /v1/chat/completions`, stream and non-stream
- `GET /v1/models`
- one static backend
- an SSE flush per chunk
- cancellation propagation
- the OpenAI error format
- a request ID
- basic Prometheus metrics (TTFT, latency)

| Covered | Partly covered | Not in Phase 1 |
|---|---|---|
| FR-EDG-01, 06, 07, 10, 11, 12, 13; NFR-04 and NFR-05 measured | FR-EDG-02 (lists every alias; per-tenant lists come in Phase 2), FR-EDG-05 (static alias map, P1-Q1), FR-EDG-08 (P1-Q2), NFR-01 (measured at 1,000 streams), NFR-11 (metrics and logs; no OpenTelemetry yet) | Auth and tenants (FR-EDG-04, FR-TEN), ledger, tokenizer fallback (FR-EDG-09), quotas, scheduler, routing and failover, `/v1/completions` (FR-EDG-03) |

**Request states in Phase 1** (spec 5.4): `Rejected_Invalid`, `Completed`, `Cancelled`, `Failed` (502) and `Failed_Midstream`. The others need later phases: auth, quota, the queue and retries.

---

## 2. Request path

```mermaid
sequenceDiagram
    autonumber
    participant C as Client
    participant E as Edge (Phase 1)
    participant B as Backend (mock or vLLM)

    C->>E: POST /v1/chat/completions
    E->>E: Request ID (UUIDv7), body limit, parse model and stream
    E->>E: Alias → backend model (static map)
    E->>E: Rewrite model, set stream_options.include_usage
    E->>B: Forward (request context, so a cancel reaches B)
    alt stream
        loop each SSE event
            B-->>E: data: {...}
            E-->>C: same bytes, flushed at once
        end
        B-->>E: usage chunk, [DONE]
        E-->>C: usage chunk (only if the client asked), [DONE]
    else non-stream
        B-->>E: JSON body (bounded)
        E-->>C: JSON + X-Flowgate-Backend, X-Flowgate-Queue-Ms
    end
    Note over C,B: Client leaves → request context ends → the upstream connection closes within 100 ms
```

---

## 3. Files

```
cmd/
  flowgate/main.go          serve now mounts the edge; new backend and alias settings
  loadgen/main.go      (+)  minimal load generator for the overhead benchmark (P1-Q5)
internal/
  edge/
    edge.go                 Handler: routes, wiring, Backends interface
    middleware.go           request ID, body limit, panic recovery, access log
    chat.go                 POST /v1/chat/completions: parse, rewrite, forward
    sse.go                  SSE event reader and writer (one event at a time, bounded)
    upstream.go             tuned http.Transport, status mapping, stall timer
    models.go               GET /v1/models
    errors.go               OpenAI error format, reason codes
    metrics.go              flowgate_* metrics
    static.go               static alias → backend resolver; Phase 4 replaces it with route
  loadgen/             (+)  closed-loop SSE load: TTFT and gap percentiles
  smoketest/smoke_test.go   now also streams through the gateway
docs/
  decisions/0004-sse-proxy.md
  benchmarks.md             Phase 1 section
scripts/
  sdk_check.py         (+)  official Python openai client against the gateway
docker-compose.yml          gateway points at mock-a, alias chat-large → model-v1
.github/workflows/ci.yml    smoke job also runs sdk_check.py
```

`internal/mockbackend` gets no changes. Its `ActiveStreams()` counter (the Phase 0 T0-09 hook) is what the cancellation tests read.

---

## 4. Design

### 4.1 Settings (new bootstrap keys)

| Key | Default | Meaning |
|---|---|---|
| `FLOWGATE_BACKEND_URL` | none, required for `serve` | The one static backend, for example `http://mock-a:9000` |
| `FLOWGATE_BACKEND_API_KEY` | empty | Sent as `Authorization: Bearer` to the backend (hosted APIs). Never logged. |
| `FLOWGATE_MODEL_ALIASES` | none, required | `alias=backend_model` pairs, comma-separated (P1-Q1) |
| `FLOWGATE_MAX_BODY_BYTES` | 4 MiB | FR-EDG-12 |
| `FLOWGATE_MAX_RESPONSE_BYTES` | 16 MiB | Cap on a non-stream response body (NFR-09) |
| `FLOWGATE_MAX_EVENT_BYTES` | 1 MiB | Cap on one SSE event (NFR-09) |
| `FLOWGATE_UPSTREAM_STALL_TIMEOUT` | 60 s | No bytes from the backend for this long ends the request |
| `FLOWGATE_UPSTREAM_TIMEOUT` | 10 min | Hard cap on one upstream request |

### 4.2 Request handling (FR-EDG-01, 05, 12, 13)

- **Read and parse.** Read the body up to the cap (413 above it). Then read only `model`, `stream` and `stream_options` with `gjson`. There's no full decode; the backend validates everything else.
- **Rewrite only two fields** with `sjson`, so every other byte, including unknown fields like `mock.completion_tokens`, reaches the backend unchanged:
  - `model` becomes the backend model.
  - For streams only, `stream_options.include_usage` is set to `true`. Other keys inside `stream_options` are kept.
- **Unknown alias:** 404 `model_not_found`.
- **Headers to the backend:** `Content-Type`, `Accept`, `X-Request-Id: <Flowgate request ID>`, and `Authorization` only from `FLOWGATE_BACKEND_API_KEY`.
- **Headers never forwarded:** the client's `Authorization` (it becomes Flowgate's own key in Phase 2), hop-by-hop headers and `Accept-Encoding`.

### 4.3 Streaming (FR-EDG-06, 08)

- **One event at a time.** A bounded SSE reader returns one event at a time. The edge writes the event's original bytes to the client and flushes at once. At most one event is held in memory; the whole stream never is (16.2).
- **No JSON decode per event.** `gjson` checks each event for `usage` and empty `choices`, and the reader spots `[DONE]`.
- **Usage chunk:** read for the log and metrics, then forwarded only if the client asked for it, so a client sees exactly what it requested (P1-Q2).
- **TTFT** is the time from request received to the first chunk with content written to the client. The role-only first chunk doesn't count, since the mock sends it with token 0.
- **Overhead per request** is TTFT minus the upstream TTFT (upstream request sent → first content chunk received).
- **Response `model` field:** left as the backend's model name (P1-Q3).

### 4.4 Cancellation (FR-EDG-07, NFR-05)

- **One goroutine per request, no extra goroutines.** The upstream request uses the client's request context. When the client leaves, Go's server cancels that context, the transport aborts the read, and the upstream connection closes. The mock sees the disconnect at once (T0-09).
- **Write errors** to the client also end the loop.
- **Stall timer:** a `time.AfterFunc` that cancels a derived context, reset on every event (4.1).

### 4.5 Errors (FR-EDG-10, FR-QUO-07)

All errors use the OpenAI format `{"error":{"message","type","code"}}` and carry `X-Flowgate-Request-Id`.

| Situation | Client gets | Outcome |
|---|---|---|
| Bad JSON, `model` missing or not a string | 400 `invalid_request_error` | `rejected_invalid` |
| Unknown alias | 404 `model_not_found` | `rejected_invalid` |
| Body too large | 413 `request_too_large` | `rejected_invalid` |
| Backend unreachable, 5xx, or failure before the first token | 502 `upstream_error` | `failed` |
| Backend 401 or 403 (gateway misconfigured) | 502 `upstream_error` | `failed` |
| Backend 429 (overloaded) | **503** `backend_overloaded`. Capacity is never a 429 (FR-QUO-07). | `failed` |
| Backend other 4xx | Same status and body, passed through: it describes the client's request | `rejected_invalid` |
| Failure after the first token | SSE event `data: {"error":{...,"code":"stream_interrupted"}}`, then close with no `[DONE]` (P1-Q4) | `failed_midstream` |
| Client left | Nothing (client gone) | `cancelled` |

### 4.6 Headers to the client (FR-EDG-11)

- **Every response:** `X-Flowgate-Request-Id` (UUIDv7, D-5).
- **Non-stream responses also:** `X-Flowgate-Backend` (backend URL host) and `X-Flowgate-Queue-Ms`, always `0` until the scheduler arrives in Phase 3.
- **The client's `X-Request-Id`** is logged as `client_request_id` and not forwarded.

### 4.7 Upstream transport

- **Connection pool:** `MaxIdleConns` and `MaxIdleConnsPerHost` both 1,024, and `MaxConnsPerHost` 0 (unlimited). Note that `MaxIdleConnsPerHost: 0` does **not** mean unlimited: Go falls back to 2, which would force new connections constantly under load.
- **Timeouts:** 2 s dial, 90 s idle-connection timeout.
- **Protocol:** HTTP/1.1, as vLLM and the mock speak.
- **No compression:** `DisableCompression: true`, so the backend never gzips (and buffers) an SSE stream.

### 4.8 Metrics (NFR-11)

Labels are `{model, outcome}` in Phase 1; Phase 2 adds `tenant`.

| Metric | Type | Notes |
|---|---|---|
| `flowgate_requests_total{model,outcome}` | counter | |
| `flowgate_ttft_seconds{model}` | histogram | Client-observed, streams only |
| `flowgate_upstream_ttft_seconds{model}` | histogram | |
| `flowgate_proxy_overhead_seconds` | histogram | Per request: TTFT − upstream TTFT. Buckets from 0.1 ms to 100 ms. |
| `flowgate_chunk_forward_seconds` | histogram | Upstream event read → client flush done (NFR-04) |
| `flowgate_request_duration_seconds{model,outcome}` | histogram | |
| `flowgate_inflight` | gauge | |

### 4.9 Access log

One JSON line per request when it ends:

- `request_id`, `client_request_id`
- `model` (alias), `backend_model`, `stream`
- `status`, `outcome`
- `ttft_ms`, `upstream_ttft_ms`, `total_ms`
- `prompt_tokens` and `completion_tokens` from usage, when present

It never includes prompt or completion text (NFR-10). T1-14 checks this.

### 4.10 Loadgen v0 (`cmd/loadgen`, `internal/loadgen`) **(+)**

- **What it does:** a closed loop with N concurrent workers, each sending streaming requests for a duration. It reports TTFT p50/p90/p99/max, the gap between chunks (p50/p99/max), total time and error counts, as text or JSON.
- **Flags:** `-url`, `-model`, `-concurrency`, `-duration`, `-completion-tokens` (sets `mock.completion_tokens`), `-prompt-bytes`.
- **Phase 6** adds tenant profiles, open-loop rates and the demo scenarios.

### 4.11 Overhead benchmark (NFR-01, NFR-04)

- **Where:** native processes on this laptop, no Docker networking, with the machine recorded. It does not run in CI (shared runners are noisy). See P1-Q7.
- **Mock settings:** `max_concurrent_decodes` 2,000 and slowdown 0, so the mock never queues. `ttft_base_ms` 50, `decode_tps` 50, completion 50 tokens.
- **Runs:**
  1. loadgen → mock directly, 1,000 concurrent streams for 60 s.
  2. loadgen → gateway → mock, same settings.
- **Recorded:**
  - TTFT p50 and p99 for both runs, and the difference between them.
  - The gateway's per-request `flowgate_proxy_overhead_seconds` p99. This is the direct measure for NFR-01: < 5 ms.
  - `flowgate_chunk_forward_seconds` p99 (NFR-04: < 1 ms).
- **Writing it down:** all numbers go in `docs/benchmarks.md` with date and commands. A missed target is recorded with the reason (spec section 13).

### 4.12 Compose and smoke

- **Compose:** the gateway gets `FLOWGATE_BACKEND_URL=http://mock-a:9000` and `FLOWGATE_MODEL_ALIASES=chat-large=model-v1`.
- **Smoke test:** also streams `chat-large` through the gateway and checks `[DONE]` and `X-Flowgate-Request-Id`.
- **CI smoke job:** installs a pinned `openai` Python package and runs `scripts/sdk_check.py`, which streams and non-streams through the gateway.

### 4.13 Shutdown

Open streams get `FLOWGATE_SHUTDOWN_TIMEOUT` (10 s), then their connections close and each request ends as `failed_midstream`. Draining longer streams is Phase 7 hardening.

---

## 5. Tables

**Phase 1 adds no tables.** The ledger and request records come in Phase 2. Until then the access log (4.9) is the only per-request record.

---

## 6. Tests

Tests run in-process: a real `mockbackend.Server` behind `httptest`, the edge handler behind `httptest`, and real HTTP between them. Edge cases use a scripted fake backend.

| ID | Test | Covers |
|---|---|---|
| T1-01 | Non-stream: the client gets the backend's JSON with `X-Flowgate-Request-Id`, `X-Flowgate-Backend` and `X-Flowgate-Queue-Ms: 0` | FR-EDG-01, 11 |
| T1-02 | The body the backend receives equals the client's, byte for byte, except `model` and `stream_options` (unknown fields, nested `stream_options` keys, non-stream requests untouched) | FR-EDG-05, 13 |
| T1-03 | Usage: forwarded when the client asked, stripped when it didn't, and logged either way | FR-EDG-08 |
| T1-04 | No buffering: with the mock at 10 tok/s, every gap at the client is ≥ 50 ms (no bursts), and `chunk_forward` p99 < 1 ms | FR-EDG-06, NFR-04 |
| T1-05 | Client disconnect mid-stream, while waiting at the backend, and on a non-stream request: the mock's `ActiveStreams()` reaches 0 within 100 ms. The measured times are logged. | FR-EDG-07, NFR-05 |
| T1-06 | Every row of the error table in 4.5, including backend 429 → 503 | FR-EDG-10, FR-QUO-07 |
| T1-07 | Mock crash fault after 2 tokens: the client gets 2 chunks, then the error event, and no `[DONE]` | 5.4 `Failed_Midstream` |
| T1-08 | Stall: a backend that goes silent after one chunk ends with the error event once the stall timeout passes | 4.4 |
| T1-09 | `GET /v1/models` lists the aliases in OpenAI list format | FR-EDG-02 |
| T1-10 | `openai-go` streams and non-streams through the gateway (in-process) | Acceptance: official client |
| T1-11 | `scripts/sdk_check.py` with the Python `openai` client against the Compose stack, changing only the base URL | Acceptance: official client |
| T1-12 | Metrics: counters per outcome, histogram counts, `flowgate_inflight` back to 0 | NFR-11 |
| T1-13 | Request ID: valid and unique UUIDv7; in the log; sent upstream as `X-Request-Id`. The client's `X-Request-Id` is logged and not forwarded. The client's `Authorization` is never forwarded. | FR-EDG-11, D-5 |
| T1-14 | A unique marker in the prompt never appears in logs or metrics | NFR-10 |
| T1-15 | Settings: required keys, alias parsing, a bad backend URL, all errors reported together | 4.1 |
| T1-16 | Loadgen: percentiles are correct on a fixed list of samples, and a short run against the mock completes | 4.10 |
| T1-17 | Compose smoke streams through the gateway | 4.12 |

The purity check, the coverage gate and every Phase 0 test keep running unchanged.

---

## 7. Acceptance checks and their evidence

| Spec acceptance check | Evidence |
|---|---|
| The official OpenAI Python or JS client works with only a base URL change | T1-11 (Python, in CI), plus T1-10 (Go) |
| Chunks arrive without buffering | T1-04 |
| A client disconnect cancels the upstream call within 100 ms | T1-05, read from the mock's active-stream counter |
| Proxy overhead p99 is measured and recorded | Benchmark in 4.11, recorded in `docs/benchmarks.md` |

---

## 8. Commit sequence

1. `test(edge): proxy contract tests (FR-EDG-01, 05, 06, 07, 13)`, with the handler skeleton (red)
2. `feat(edge): streaming proxy to one static backend (FR-EDG-01, 05, 06, 07, 08, 13)`
3. `feat(edge): OpenAI errors, status mapping, stall timeout (FR-EDG-10, FR-QUO-07)`
4. `feat(edge): request ID, headers, access log, metrics (FR-EDG-11, NFR-11)`
5. `feat(edge): GET /v1/models (FR-EDG-02)`
6. `feat(loadgen): minimal closed-loop SSE load generator`
7. `chore: compose routes the gateway to mock-a; SDK check in CI`
8. `docs: ADR-0004 SSE proxy, Phase 1 benchmarks`

---

## 9. Open questions (answer before coding)

| ID | Question | Recommendation |
|---|---|---|
| P1-Q1 | Model aliases come from the database in Phase 2. Should Phase 1 use a static map in bootstrap config (`FLOWGATE_MODEL_ALIASES=chat-large=model-v1`), or pass `model` through unchanged until Phase 2? | Static map. It exercises the FR-EDG-05 rewrite and FR-EDG-13 byte-preservation path now, and Phase 2 only swaps where the map comes from. |
| P1-Q2 | FR-EDG-08 (always ask the backend for usage) is listed under Phase 2 in the build list. Do it in Phase 1? | Yes. It changes the bytes clients receive, so it belongs with the streaming-correctness tests. The edge strips the usage chunk when the client didn't ask for it. |
| P1-Q3 | Should the response `model` field be rewritten back to the alias? | No. Leave the backend's name: no per-chunk rewrite, and it shows which version served a request during a canary. `X-Flowgate-Backend` says the same for non-stream requests. |
| P1-Q4 | Status mapping and the mid-stream error event in 4.5. OK? | Yes. The Python and JS clients raise an error when an SSE event carries an `error` object, so failures surface instead of looking like a short answer. |
| P1-Q5 | Pull a minimal `cmd/loadgen` forward from Phase 6, since the overhead check needs a load tool? | Yes, kept minimal (4.10). Phase 6 extends it. |
| P1-Q6 | Which official client for the acceptance check? | Python `openai`, pinned. Python 3.13 is installed here, and CI installs it in the smoke job. |
| P1-Q7 | Where does the overhead benchmark run? | Natively on this laptop, recorded with the machine and commands. Not in CI: shared runners are too noisy to compare against a 5 ms target. |
