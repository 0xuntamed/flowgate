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
