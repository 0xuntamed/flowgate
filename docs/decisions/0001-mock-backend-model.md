# ADR-0001: The mock backend's timing is a pure, integer state machine

**Status:** accepted, 2026-10-22 (Phase 0)
**Requirements:** FR-MCK-01 to FR-MCK-06, FR-TRC-05, FR-TRC-08, FR-TOK-05

## Context

Flowgate needs a mock backend to develop, test and demo without a GPU (spec section 11). The spec also says the mock is the basis of the replay simulator's backend latency model (FR-TRC-05), and replay output must be byte-identical for the same trace, config and seed (FR-TRC-08).

## Decision

The timing lives in `internal/backendmodel`, a pure package checked by `internal/archtest`.

- **One state machine.** `Engine.Step(now, event) → actions`, with the same shape as the scheduler. The mock server drives it with a real clock (`internal/mockbackend/driver.go`). Tests drive it with a virtual clock, and Phase 5 replay will too.
- **Integer math only.** Times are in microseconds and factors in permille. Floats can give different results on different CPUs (fused multiply-add on arm64), which would break byte-identical replay.
- **Per-request plan.** When a request arrives, `NewPlan` decides its completion length and faults from a splitmix64 generator. The generator is seeded with `mix(seed) XOR fnv64a(raw body)`. The same seed and body always give the same tokens, chunk boundaries, usage and faults, whatever the arrival order or concurrency. Every draw happens in a fixed order, so changing one rate never changes another fault's decisions. splitmix64 is used instead of `math/rand` because its output is fully specified and can never change between Go versions.

### Formulas

| Quantity | Rule |
|---|---|
| Prompt tokens | Σ over messages of (4 + Σ over whitespace-separated words of ⌈bytes ÷ 4⌉). This is deliberately not the gateway's estimate, so the estimation error (FR-TOK-05) is real. |
| Completion tokens | `mock.completion_tokens` from the body if present. Otherwise uniform in [`completion_min`, `completion_max`]. Then capped by `max_completion_tokens` / `max_tokens` (finish reason `length`), with a minimum of 1. |
| Admission | Run if fewer than `max_concurrent_decodes` streams are running; otherwise wait in FIFO order. |
| Time to first token, from admission | `ttft_base + ttft_per_prompt_token × prompt_tokens`, plus the slow-start extra if that fault hits. |
| Gap between tokens (µs) | `1,000,000 × (1000 + slowdown‰ × (running − 1)) ÷ (decode_tps × 1000)`, rounded down. `running` is counted when each token is sent. |
| KV-cache use (‰) | `min(1000, 1000 × Σ over running streams of (prompt + sent) ÷ kv_capacity_tokens)`, unless the override is set. |
| Crash | When the token after `crash_after_tokens` is due, the stream ends with no usage and no `[DONE]`, and the connection drops. A value at or above the completion length never fires. |

### Known simplifications

- **Scheduled times are not recomputed.** A token time or time to first token that is already scheduled keeps its value when the running count changes; only later gaps use the new count.
- **Prefill doesn't contend.** Prefill time doesn't depend on concurrency.
- **The waiting queue is unbounded.** In the mock it waits without limit; the gateway's own queues are the ones that must be bounded.

## Consequences

- **Replay uses the same code.** Replay can use this exact model (FR-TRC-05), so the fidelity check (FR-TRC-11) compares like with like.
- **Output is pinned.** `testdata/golden/mock/stream.sse` and the golden fault counts in `plan_test.go` fix the output. Changing the generator, the draw order or a formula changes them, and with them every recorded replay. That should be a deliberate change with its own ADR.
- **Speed risk for Phase 5.** The engine works per token. Replaying 1 million trace entries in under 60 s (NFR-07) may need a coarser per-request path in Phase 5. That path must be tested to agree with this one.
