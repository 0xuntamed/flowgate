# Phase 2 plan — Tenants, keys and usage ledger

**Status:** approved 2026-10-22, with the recommended answers to P2-Q1 to P2-Q8 · against spec v1.1
Items marked **(+)** go beyond the Phase 2 build list (approved with the plan).

---

## 1. Scope

From spec section 15, Phase 2 builds:

- tenants
- hashed API keys and key revocation
- auth middleware
- model aliases and price entries
- token counting: backend usage, with a tokenizer fallback
- idempotent request records, written by an async batched writer
- the usage export endpoint

| Covered | Partly covered | Not in Phase 2 |
|---|---|---|
| FR-EDG-02, 04, 09; FR-TEN-01 to 06; FR-LED-01 to 04, 06, 07; FR-CFG-05; MR-1 to MR-5; INV-6 (ledger part) and INV-9 | FR-TOK-01 and 05 (the estimator and its error metric; reservations come in Phase 3) | Quotas and settlement (FR-TOK-02 to 04, INV-8), config versions (FR-CFG-01 to 03), the spool (FR-LED-05, Phase 7), routes and pools |

**New request state:** `Rejected_Auth` (401) becomes reachable.

---

## 2. Request path

The new steps are numbered and marked **new**; the rest is unchanged from Phase 1.

1. Request ID.
2. **New:** auth. `Authorization: Bearer` → key hash → tenant, from the in-memory directory.
3. Body limit and parse.
4. Alias → backend model, now from the database, plus the **new** tenant allow-list check.
5. **New:** estimate prompt tokens.
6. **New:** ledger backpressure check.
7. Proxy.
8. Usage, or the **new** estimate fallback.
9. **New:** cost.
10. Access log, metrics and the **new** ledger row.

The hot path never queries Postgres. Everything it needs comes from an in-memory **directory snapshot**: keys, tenants, aliases and prices.

---

## 3. Files

```
migrations/00002_tenants_ledger.sql    tables in section 5
internal/
  tenant/
    keys.go          key format, generation, SHA-256 hashing
    directory.go     immutable snapshot: keys, tenants, aliases, prices (lookups only)
    loader.go        polls Postgres every 2 s, swaps atomically, keeps the last good snapshot
    store.go         admin-side reads and writes (pgx)
  tokens/
    estimate.go      calibrated chars ÷ k estimator (FR-TOK-01), pluggable
  record/
    row.go           one ledger row
    cost.go          MR-3 with overflow check; price in effect at arrival (MR-4)
    writer.go        bounded buffer, batched idempotent insert, retry, shutdown flush
  admin/        (+)  admin API: tenants, keys, aliases, prices, usage export (FR-LED-07)
  edge/              auth middleware, allow-list, estimate, usage fallback, ledger enqueue
  crashtest/    (+)  kill-the-gateway test (build tag crash)
cmd/flowgate/        wires the loader, writer and admin API; new `admin-key` command
cmd/loadgen/         new -api-key flag
scripts/sdk_check.py creates its own tenant and key through the admin API
docs/decisions/0005-tenants-and-ledger.md
```

---

## 4. Design

### 4.1 Keys (FR-EDG-04, FR-TEN-01 to 03)

- **Format:** `fg_<8-char id>_<43-char secret>`, base62, with 256 bits of randomness.
- **Display prefix:** `fg_<id>`.
- **Storage:** only `sha256(full key)`. The keys are high-entropy random, so a fast hash is right; bcrypt would only slow every request.
- **Shown once:** the full key appears only in the create response (FR-TEN-03).
- **Logs** carry the prefix at most, never the key.
- **Failures:** a missing, malformed, unknown or revoked key gets 401 with code `invalid_api_key` and no ledger row (D-5). They're counted in `flowgate_auth_failures_total{reason}`.

### 4.2 Directory snapshot and revocation

- **Loading:** the loader reads all tenants, active keys, aliases and prices every **2 s** and swaps an atomic pointer.
- **Revocation:** a revoked key fails within 2 s plus the load time, under the 5 s limit (FR-TEN-02). Admin writes also trigger an immediate reload in the same process.
- **Postgres down:** the last good snapshot keeps serving (FR-CFG-04).
- **Startup:** the gateway isn't ready until the first load succeeds (P2-Q7).
- **Metrics:** `flowgate_directory_age_seconds` and `flowgate_directory_reload_errors_total`.
- **Phase 4** turns this into versioned config snapshots (P2-Q1).

### 4.3 Allow-lists (FR-TEN-05, FR-EDG-02)

- A tenant's `allowed_models`, when empty, means every alias. When set, it restricts the tenant to those aliases.
- A disallowed alias gets **404** `model_not_found`, the same as an unknown one, so other tenants' models aren't revealed.
- `GET /v1/models` lists only the tenant's allowed aliases.

### 4.4 Aliases and the backend

- Aliases (`alias → backend_model`, plus the estimator's `chars_per_token_milli`) move from `FLOWGATE_MODEL_ALIASES` to the database.
- The backend URL stays in `FLOWGATE_BACKEND_URL` until routes arrive in Phase 4.

### 4.5 Token counting (FR-TOK-01, 05, FR-EDG-09)

- **Estimator** (P2-Q2): prompt tokens = Σ over messages of (4 + ⌈chars ÷ k⌉), with k per alias (default 4.0).
- **When the backend sends usage**, it's used. `flowgate_token_estimate_error{model}` records (estimate − actual) ÷ actual for the prompt.
- **When it doesn't** (FR-EDG-09):
  - Prompt tokens are the estimate.
  - Completion tokens are estimated from the streamed content, counted chunk by chunk without keeping the text.
  - The row gets `usage_estimated = true`.

### 4.6 Cost (MR-1 to 5, FR-LED-03)

- **Formula:** `cost = prompt × input_price + completion × output_price`, in pico-USD, with an overflow-checked multiply.
- **Which price:** the entry in effect at `arrived_at`, found by binary search on `effective_from`.
- **Append-only:** price entries can't be changed. A database trigger rejects UPDATE and DELETE.
- **No price for an alias:** `cost_pico_usd` is NULL, and `flowgate_unpriced_requests_total` is counted (P2-Q5).

### 4.7 Ledger writer (FR-LED-01, 02, 04)

- **One row per authenticated request,** whatever its outcome, enqueued when the request ends.
- **Buffer:** bounded at 50,000 rows by default.
- **Flushes** happen every **1 s** or every 500 rows, whichever comes first, as one `INSERT … SELECT FROM unnest(…) ON CONFLICT (tenant_id, request_id) DO NOTHING`. That makes the writes idempotent (FR-LED-02).
- **Failed flushes** keep their rows and retry with backoff.
- **Backpressure** (P2-Q3):
  - Above 80% full, new chat requests get 503 `ledger_backpressure`, recorded as `Rejected_Capacity` with a new reason code. Their rows still fit in the headroom.
  - At 100%, enqueueing blocks. Rows are never dropped (FR-LED-04).
  - Each case logs an alert.
- **Graceful shutdown** flushes everything. A kill loses at most the rows not yet flushed: about one flush interval (section 7).
- **Metrics:** `flowgate_ledger_buffer_rows`, `…_rows_written_total`, `…_flush_seconds`, `…_flush_errors_total` and `…_backpressure_total`.

### 4.8 Admin API (FR-CFG-05, FR-LED-07) **(+)**

All under `/admin/v1`, protected by the separate admin key (P2-Q4). A tenant key gets 401.

| Endpoint | Purpose |
|---|---|
| `POST /tenants`, `GET /tenants` | name, weight, priority_class, allowed_models |
| `PATCH /tenants/{id}` | weight, priority, allow-list |
| `POST /tenants/{id}/keys` | create a key; the response is the only time it's shown |
| `GET /tenants/{id}/keys` | prefix, name, created, revoked; never hashes |
| `POST /keys/{id}/revoke` | revoke a key |
| `POST /model-aliases`, `GET /model-aliases` | alias, backend model, k |
| `POST /prices`, `GET /prices?model=` | append-only |
| `GET /usage?from=&to=&group_by=tenant,model,hour&tenant=` | Requests, tokens and cost, summed in Postgres `numeric`. Totals are returned as decimal strings (pico-USD and USD), so JSON clients can't lose precision. |

Usage is aggregated at query time over `request_record`, using an index (FR-LED-06). A rollup table waits until the dashboard needs it.

---

## 5. Tables (`00002_tenants_ledger.sql`)

```sql
CREATE TABLE tenant (
  id              uuid PRIMARY KEY,
  name            text NOT NULL UNIQUE,
  weight          int  NOT NULL DEFAULT 1 CHECK (weight >= 1),
  priority_class  text NOT NULL DEFAULT 'normal' CHECK (priority_class IN ('high','normal','low')),
  allowed_models  text[] NOT NULL DEFAULT '{}',          -- empty: every alias
  created_at      timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE api_key (
  id          uuid PRIMARY KEY,
  tenant_id   uuid NOT NULL REFERENCES tenant(id),
  key_hash    bytea NOT NULL UNIQUE,                     -- sha256 of the full key
  prefix      text NOT NULL,
  name        text NOT NULL DEFAULT '',
  created_at  timestamptz NOT NULL DEFAULT now(),
  revoked_at  timestamptz
);
CREATE TABLE model_alias (
  id                     uuid PRIMARY KEY,
  name                   text NOT NULL UNIQUE,
  backend_model          text NOT NULL,
  chars_per_token_milli  int  NOT NULL DEFAULT 4000 CHECK (chars_per_token_milli > 0),
  created_at             timestamptz NOT NULL DEFAULT now()
);
CREATE TABLE price_entry (                                -- append-only (trigger)
  id                         uuid PRIMARY KEY,
  model_alias_id             uuid NOT NULL REFERENCES model_alias(id),
  input_pico_usd_per_token   bigint NOT NULL CHECK (input_pico_usd_per_token >= 0),
  output_pico_usd_per_token  bigint NOT NULL CHECK (output_pico_usd_per_token >= 0),
  effective_from             timestamptz NOT NULL,
  created_at                 timestamptz NOT NULL DEFAULT now(),
  UNIQUE (model_alias_id, effective_from)
);
CREATE TABLE request_record (
  tenant_id          uuid NOT NULL REFERENCES tenant(id),
  request_id         uuid NOT NULL,                      -- UUIDv7 from the gateway
  client_request_id  text,
  model_alias        text NOT NULL,
  backend            text,                               -- backend_id in Phase 4 (P2-Q6)
  backend_model      text,
  config_version     int,                                -- NULL until Phase 4
  stream             bool NOT NULL,
  status_code        smallint NOT NULL,
  outcome            text NOT NULL,
  error_code         text,
  prompt_tokens      int,
  completion_tokens  int,
  usage_estimated    bool NOT NULL DEFAULT false,
  cost_pico_usd      bigint,                             -- NULL: no price
  arrived_at         timestamptz NOT NULL,
  queue_wait_ms      int NOT NULL DEFAULT 0,
  ttft_ms            int,
  total_ms           int NOT NULL,
  PRIMARY KEY (tenant_id, request_id)
);
CREATE INDEX request_record_tenant_time ON request_record (tenant_id, arrived_at);
CREATE INDEX request_record_time ON request_record (arrived_at);
```

---

## 6. Tests

All tests that touch Postgres use testcontainers.

| ID | Test | Covers |
|---|---|---|
| T2-01 | Key generation, format, prefix and hash; malformed keys rejected; keys unique | FR-EDG-04 |
| T2-02 | Missing, malformed, unknown and revoked keys → 401 `invalid_api_key`; no ledger row; counted by reason; never logged in full | FR-EDG-04, D-5 |
| T2-03 | A key revoked through the admin API fails within 5 s | FR-TEN-02 |
| T2-04 | Directory: atomic swap; Postgres stopped → the last snapshot keeps serving; not ready before the first load | FR-CFG-04 |
| T2-05 | Allow-list: a disallowed alias → 404; `/v1/models` shows only allowed aliases; an empty list allows all | FR-TEN-05, FR-EDG-02 |
| T2-06 | Cost table: $0.50/1M, $0.0375/1M, zero price, large token counts, overflow error, effective_from boundaries, no price → NULL | MR-1 to 5 |
| T2-07 | The price trigger rejects UPDATE and DELETE | MR-4 |
| T2-08 | Exactly one row per authenticated request, for each outcome: completed (stream and non-stream), cancelled, failed, failed_midstream, rejected (404, bad JSON, 413). 0 rows for auth failures. | INV-6, FR-LED-01 |
| T2-09 | Writing the same batch twice → one row each | FR-LED-02 |
| T2-10 | Writer: flushes at N and at the interval; Postgres down → rows held, then written, none lost; 80% full → 503 `ledger_backpressure`; full → enqueue blocks; shutdown flushes everything | FR-LED-04 |
| T2-11 | Mock `omit_usage` → `usage_estimated = true` with estimated counts; with usage → false | FR-EDG-09 |
| T2-12 | Estimator: calibration per alias; the estimate-error metric is observed | FR-TOK-01, 05 |
| T2-13 | Usage export: each `group_by`, from/to bounds, totals as strings, bad parameters → 400, admin key required | FR-LED-06, 07 |
| T2-14 | **Tenant isolation:** rows are tagged with the right tenant; export filtered per tenant; A can't use a B-only alias or see it in `/v1/models`; a tenant key on the admin API → 401 | FR-TEN-06, INV-9, FR-CFG-05 |
| T2-15 | Admin API: the full create/list/revoke flow; a key is shown once; validation errors; wrong admin key → 401 | FR-TEN-02, 03 |
| T2-16 | Crash test (build tag `crash`), section 7 | Acceptance |
| T2-17 | Migration 00002 applies; status shows version 2 | |
| T2-18 | Smoke test and Python SDK check create their own tenant and key, then pass | |

**Not a test:** the 100-stream overhead benchmark is rerun with auth and the ledger on, to check for a regression, and recorded in `docs/benchmarks.md`.

---

## 7. Acceptance checks and their evidence

| Spec acceptance check | Evidence |
|---|---|
| A wrong or revoked key → 401, revocation within 5 s | T2-02, T2-03 |
| Exactly one ledger row per authenticated request | T2-08 (plus T2-09) |
| Cost in integer pico-USD, including a sub-nano-USD price | T2-06 |
| Tenant isolation | T2-14 |
| Crash test, with the loss window measured | T2-16 (details below) |

**How T2-16 works:**

1. It builds the gateway and runs it as a subprocess against testcontainers Postgres and an in-process mock.
2. It drives load and records every request ID the client saw complete, with its completion time.
3. It kills the gateway (`Kill`, no graceful shutdown).
4. It compares the client's list with the database.

**What it asserts:** missing rows belong only to requests that completed within the last flush interval plus a margin. The measured window goes in `docs/benchmarks.md`.

**Graceful variant:** with SIGTERM instead of a kill, it asserts that no rows are lost.

---

## 8. Commit sequence

1. `feat(db): tenants, keys, aliases, prices, request records (migration 00002)`
2. `test(tenant)`, then `feat(tenant)`: keys, directory, loader (FR-EDG-04, FR-TEN-01 to 05)
3. `test(record)`, then `feat(record)`: cost and batched idempotent writer (MR-1 to 5, FR-LED-01, 02, 04)
4. `feat(tokens): calibrated estimator (FR-TOK-01, 05)`
5. `feat(edge): auth, allow-list, usage fallback, ledger rows (FR-EDG-02, 04, 09)`
6. `feat(admin): admin API and usage export (FR-CFG-05, FR-LED-06, 07)`
7. `test(crashtest): kill the gateway under load`
8. `chore: compose, smoke, SDK check and loadgen use tenant keys`
9. `docs: ADR-0005, Phase 2 benchmarks and loss window`

---

## 9. Open questions (answer before coding)

| ID | Question | Recommendation |
|---|---|---|
| P2-Q1 | Config versions only arrive in Phase 4 (FR-CFG-01). Where do tenants, aliases and prices live until then? | Plain tables, managed by the admin API and loaded into a polled snapshot. Phase 4 wraps them in config versions. Keys stay outside versions: they're credentials, and revocation must be immediate. |
| P2-Q2 | Which tokenizer? | Calibrated chars ÷ k per alias, behind an interface. The estimate-error metric guides calibration (R-2). A real BPE tokenizer can be added later if the error is too large. |
| P2-Q3 | Ledger backpressure: "never drop" (FR-LED-04) versus staying up. | Follow the spec: 503 above 80% full, block at 100%. Consequence: until the Phase 7 spool, a Postgres outage longer than about 40 s at 1,000 req/s stops new traffic. The alternative, dropping rows with an alert, breaks FR-LED-04. |
| P2-Q4 | How is the admin key configured? | The gateway takes its SHA-256 (`FLOWGATE_ADMIN_KEY_SHA256`), and a new `flowgate admin-key` command generates a key and its hash. Compose uses a published dev-only key. |
| P2-Q5 | What happens when an alias has no price? | Record cost as NULL and count it in a metric, rather than rejecting the request or recording 0. |
| P2-Q6 | Deviations from the ER diagram: no separate `id` column, `PRIMARY KEY (tenant_id, request_id)`, and `backend` as text until Phase 4 adds a backend table. OK? | Yes. |
| P2-Q7 | Readiness now waits for the first directory load, since nothing can be authenticated without it. Once loaded, Postgres being down still leaves the gateway ready (FR-CFG-04). OK? | Yes. |
| P2-Q8 | Should the crash test be a Go test with a build tag, running the real binary, as its own CI job? | Yes. It also guards the loss window against regressions. |
