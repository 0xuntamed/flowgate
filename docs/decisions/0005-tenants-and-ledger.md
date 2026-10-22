# ADR-0005: Tenants, keys and the usage ledger

**Status:** accepted, 2026-10-22 (Phase 2)
**Requirements:** FR-EDG-02, 04, 09; FR-TEN-01 to 06; FR-TOK-01, 05; FR-LED-01 to 04, 06, 07; FR-CFG-04, 05; MR-1 to 5; INV-6, INV-9

## Context

From Phase 2 on, every request belongs to a tenant and is recorded with its tokens and cost.

- **Fast:** authentication sits on the hot path, so it must not query Postgres per request.
- **Revocation within 5 s:** a revoked key must stop working within 5 seconds.
- **Survives Postgres outages:** the gateway must keep serving when Postgres is down.
- **No lost rows:** ledger rows must never be dropped.
- **No config versions yet:** they arrive in Phase 4 (FR-CFG-01).

## Decision

1. **Keys.**
   - **Format:** `fg_<8-char id>_<43-char secret>`, base62, with 256 random bits.
   - **Storage:** only SHA-256 is stored. Keys are random, so a slow password hash would only cost time on every request.
   - **Shown once:** the key appears once, in the admin API's create response. Logs carry at most the `fg_<id>` prefix.
2. **An in-memory directory snapshot.**
   - **What it holds:** tenants, active keys, aliases and prices.
   - **Refresh:** reloaded from Postgres every 2 s (configurable up to 5 s) and swapped atomically. Admin writes reload it at once.
   - **Postgres down:** the last good snapshot keeps serving (FR-CFG-04).
   - **Startup:** the gateway isn't ready until the first load (P2-Q7).
   - **Storage until Phase 4:** plain tables, which Phase 4 wraps in config versions. Keys stay outside versions (P2-Q1).
3. **Auth failures** get 401 `invalid_api_key`. They're counted in `flowgate_auth_failures_total{reason}` and get no ledger row (D-5). A disallowed alias answers 404 `model_not_found`, the same as an unknown one, so other tenants' models stay hidden.
4. **Tokens per request:**
   - **Backend usage, when sent.** It's compared with the estimate in `flowgate_token_estimate_error` (FR-TOK-05).
   - **No usage, but output reached the client:** an estimate is recorded, and `usage_estimated` is set (FR-EDG-09). The prompt uses chars ÷ k per alias, plus 4 per message (P2-Q2). The completion is estimated from the text the client actually got.
   - **Reached the backend, no output delivered:** 0 tokens.
   - **Never reached the backend:** NULL.
5. **Cost.**
   - **Formula:** `prompt × input + completion × output`, in integer pico-USD, with an overflow check, at the price in effect at arrival.
   - **Prices are append-only,** enforced by a database trigger.
   - **No price:** cost is NULL and `flowgate_unpriced_requests_total` counts it (P2-Q5).
6. **One ledger row per authenticated request**, on every path, `/v1/models` and unknown `/v1` paths included (FR-LED-01).
   - **Batching:** a bounded buffer (50,000 rows) flushes every 1 s or every 500 rows, as one `INSERT … SELECT FROM unnest(…) ON CONFLICT (tenant_id, request_id) DO NOTHING`. Retries are therefore harmless (FR-LED-02).
   - **When Postgres fails:** the writer holds the batch and retries.
   - **Backpressure:** above 80% full, new chat requests get 503 `ledger_backpressure`. At 100%, enqueueing waits. A row is never dropped (FR-LED-04, P2-Q3).
   - **Shutdown:** the writer flushes after the HTTP server has drained.
7. **Admin API.** It lives on `/admin/v1` and accepts only the admin key, compared in constant time with its configured SHA-256 (`FLOWGATE_ADMIN_KEY_SHA256`; generate one with `flowgate admin-key`). The usage export sums in Postgres `numeric` and returns costs as decimal strings.

## Consequences

- **A hard kill loses at most the last flush interval of rows:** 1.027 s measured, and 70 to 150 ms under load (`docs/benchmarks.md`). The Phase 7 spool closes this window.
- **A long Postgres outage stops new traffic.** Once the buffer fills, which takes about 40 s at 1,000 requests/s, new traffic stops until Postgres returns. Phase 7's spool changes this as well.
- **Small changes to the data model:** `request_record` uses `PRIMARY KEY (tenant_id, request_id)` with no separate `id`, and stores `backend` as text until Phase 4 adds a backend table (P2-Q6).
- **One new reason code:** `ledger_backpressure` (503, `Rejected_Capacity`).
- **Little added latency:** about 0.05 ms at overhead p99 in an alternating A/B against Phase 1.
- **Multi-instance changes** reach other instances within their reload interval. `LISTEN/NOTIFY` (FR-CFG-03) comes with config versions in Phase 4.
