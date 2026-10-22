# ADR-0004: How the edge proxies streams

**Status:** accepted, 2026-10-22 (Phase 1)
**Requirements:** FR-EDG-01 and 05 to 13, FR-QUO-07, NFR-01, NFR-04, NFR-05, NFR-09

## Context

The edge sits between OpenAI clients and LLM backends. It must:

- add almost no latency, and never buffer a stream;
- cancel the backend when the client leaves;
- change only `model` and `stream_options` in the request;
- report failures in a way the official clients understand.

Later phases add auth, quotas, the scheduler and retries before the first token, so the design must leave room for those.

## Decision

1. **Read the request, decode almost nothing.** The body is read up to `FLOWGATE_MAX_BODY_BYTES`. `gjson` reads only `model`, `stream` and `stream_options`, and `sjson` rewrites `model` and, for streams, `stream_options.include_usage` in place. Every other byte, including formatting, key order and unknown fields, reaches the backend unchanged. The backend validates the rest.
2. **Forward one SSE event at a time.**
   - A bounded reader (`FLOWGATE_MAX_EVENT_BYTES`) returns each event's original bytes.
   - The edge writes them and flushes at once.
   - At most one event is in memory, and there's no JSON decode per event: `gjson` only checks for `usage`, empty `choices` and the first token.
3. **Send the client's headers with the first backend event.** Until then, a failure is still a plain HTTP error (502, or 503 for an overloaded backend), which is the `Failed` state. After it, the stream ends with an SSE `data: {"error": {...}}` event and no `[DONE]`, which is `Failed_Midstream`. This is also where Phase 4 can retry on another backend (FR-RTE-05, INV-10).
4. **Always ask the backend for usage; give it to the client only if asked.** The edge sets `include_usage`, so accounting always has real token counts (FR-EDG-08). The usage chunk is dropped unless the client requested it, so clients see exactly what they asked for.
5. **Cancellation follows the client's request context.** The backend request uses the client's request context, so a client that leaves closes the backend connection with no extra goroutine. That took 1.1 to 1.6 ms in tests. A stall timer, reset on every event, cuts off a backend that goes silent.
6. **Status mapping keeps quota and capacity apart.**
   - Backend 429 becomes 503: it means capacity, and 429 is reserved for a tenant's own quota (FR-QUO-07).
   - Backend 401 or 403 becomes 502: the gateway is misconfigured.
   - Other backend 4xx pass through unchanged, since they describe the client's request.
   - 5xx and transport errors become 502.
7. **Read every backend response to its end** (at most 64 KiB and 1 s after `[DONE]`), so connections return to the pool.
8. **Two measures of overhead.** Per request, the gateway's time to first token minus the backend's (`flowgate_proxy_overhead_seconds`). Per chunk, read-to-flush time (`flowgate_chunk_forward_seconds`).

## Consequences

- **Fast enough.** Per-request overhead is p99 0.74 ms at 100 streams and 1.48 ms at 1,000 on a 4-core laptop (`docs/benchmarks.md`).
- **The response `model` field is the backend's name, not the alias** (P1-Q3). That's cheaper and shows which version served a request during a canary.
- **Comments before the first event are dropped.** A backend that sends keep-alive comments before its first event doesn't get them forwarded, because the client's headers aren't sent until real data arrives.
- **A non-stream response is held whole.** It's read completely, up to `FLOWGATE_MAX_RESPONSE_BYTES`, before being sent. That's bounded and lets usage and errors be handled before anything is committed.
- **Why connections are drained:** without the drain after `[DONE]`, Go closed the backend connection whenever the chunked terminator hadn't arrived yet. 40 sequential requests opened 5 to 8 connections; with the drain, they share 1.
