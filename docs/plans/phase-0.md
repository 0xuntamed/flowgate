# Phase 0 plan — Foundation and mock backend

**Status:** approved 2026-10-22, with the recommended answers to P0-Q1 to P0-Q7 · against spec v1.1
Items marked **(+)** add to the layout in spec 14.2 (approved under P0-Q3).

---

## 1. Scope

From spec section 15, Phase 0 builds: repo layout, Docker Compose (Postgres, Prometheus), config loader, structured logging, migration runner, health endpoint, CI with the race detector, and the mock backend.

| Covered | Partly covered | Not in Phase 0 |
|---|---|---|
| FR-MCK-01 to FR-MCK-06, the 14.2 purity rule | NFR-11 (logs, `/metrics`; no OpenTelemetry yet), NFR-12 (no dashboard until Phase 6), NFR-13 (coverage gate wired now, enforced from Phase 3) | Any proxying, tenants, quotas, scheduler logic, loadgen |

---

## 2. Prerequisites on your machine

| Tool | State | Action |
|---|---|---|
| Go 1.26.2, git, Docker Desktop (running) | Installed | None |
| MinGW-w64 `gcc` | **Missing** | Install (needed for `-race`, D-8) |
| `make` | **Missing** | See P0-Q2 |
| `golangci-lint` v2 | **Missing** | Install the release binary |
| Port 5432 | **In use** (likely a local Postgres) | Compose maps Postgres to host port **25432** (55432 turned out to be in a Hyper-V reserved range, and 15432 belongs to another project) |

---

## 3. Repo setup (step 0)

1. `git init -b main` in this folder. The folder keeps its name; the Go module is named `flowgate` (P0-Q1).
2. Move `requirements-inference-gateway.md` to `docs/requirements.md`. Move this plan to `docs/plans/phase-0.md` **(+)**.
3. Add `.gitattributes` with `* text=auto eol=lf`. Golden SSE files are compared byte for byte, so a Windows checkout must not rewrite line endings.
4. Add `.gitignore` (`bin/`, coverage files, `.env`, later `web/node_modules/`).
5. Add `CLAUDE.md`:

   ```markdown
   # Flowgate
   The source of truth is `docs/requirements.md`. Follow section 16.
   Work one phase at a time. Current phase: 0. The plan is in `docs/plans/`.
   Keep `internal/sched`, `internal/limiter` and `internal/backendmodel` pure.
   Dev: Windows + MinGW-w64 gcc + Docker Desktop. Always test with `-race`. Linux CI is the final authority.
   ```

6. First commit: `chore: init repo, requirements v1.1, CLAUDE.md`.

---

## 4. Files created in Phase 0

```
cmd/
  flowgate/main.go            subcommands: serve | migrate | healthcheck | version
  mockbackend/main.go
internal/
  platform/
    config/                   bootstrap config (env + flags). Not the policy snapshots of internal/config (Phase 4).
    logging/                  slog JSON setup
    db/                       pgx pool, ping with backoff
    migrate/                  goose runner over embedded SQL
    httpserver/               server, graceful shutdown, /healthz /readyz /metrics
  backendmodel/          (+)  PURE latency and contention model. The mock uses it now; replay uses it in Phase 5.
  mockbackend/           (+)  HTTP server, SSE writer, metrics, runtime fault control
  archtest/              (+)  purity and import checks (test-only)
  sched/doc.go                placeholder, so the purity check has a target
  limiter/doc.go              placeholder
migrations/
  embed.go                    //go:embed *.sql
  00001_baseline.sql          no-op, marks version 1
deploy/                  (+)
  prometheus/prometheus.yml
docs/
  requirements.md
  plans/phase-0.md       (+)
  decisions/0001-mock-backend-model.md
  decisions/0002-bootstrap-config.md
  decisions/0003-purity-check.md
  benchmarks.md
testdata/
  archtest/violations/        fixture packages that must fail the check
  golden/mock/                golden SSE streams
Dockerfile
docker-compose.yml
Makefile                      (see P0-Q2)
.golangci.yml
.github/workflows/ci.yml
README.md                     stub: how to run the stack
```

---

## 5. Design by component

### 5.1 Bootstrap config (`internal/platform/config`)

- Environment variables (`FLOWGATE_*` for the gateway, `MOCK_*` for the mock), overridden by flags. No YAML dependency in Phase 0.
- Typed struct with defaults. Validation reports **all** bad fields at once, then the process exits.
- An unknown `FLOWGATE_*` or `MOCK_*` variable logs a warning, which catches typos.
- Phase 0 gateway keys: `LISTEN_ADDR` (`:8080`), `DATABASE_URL`, `LOG_LEVEL` (`info`), `LOG_FORMAT` (`json`), `SHUTDOWN_TIMEOUT` (`10s`).

### 5.2 Logging (`internal/platform/logging`)

- `log/slog` with the JSON handler. Fields: `time`, `level`, `msg`, `component`; `request_id` joins in Phase 1.
- Neither binary ever logs request or response bodies (NFR-10).

### 5.3 Gateway binary (Phase 0 subset)

- `flowgate serve`: HTTP server with `/healthz`, `/readyz` and `/metrics` (Go runtime and process metrics). Graceful shutdown on SIGINT and SIGTERM.
- `/healthz`: 200 whenever the process is up.
- `/readyz`: 200 once startup is done. The JSON body reports `postgres: ok | unreachable` and `schema_version`. **Postgres being down does not make it not-ready**, because FR-CFG-04 requires serving without Postgres (P0-Q6).
- If Postgres is unreachable at start, the gateway serves anyway, retries the ping with backoff, and logs each state change.
- `flowgate migrate up | status`: the only way migrations run. `serve` never migrates, so several instances can't race on the schema.
- `flowgate healthcheck`: calls its own `/healthz`. Compose health checks use it, because the distroless image has no `curl`.

### 5.4 Migrations

- `goose` v3 as a library, with SQL files embedded in the binary.
- Phase 0 has no domain tables (section 6).

### 5.5 Backend model (`internal/backendmodel`, pure) **(+)**

The mock's timing is a pure discrete-event state machine with the same shape as the scheduler: `Step(state, event, now) → (state, actions)`.

- The mock server drives it with a real clock. Tests drive it with a virtual clock, and Phase 5 replay will too. This is how FR-TRC-05 ("this mock is also the basis of the backend latency model") stays true by construction rather than by copying formulas.
- **Integer math only.** Time is in microseconds; factors are in permille (thousandths). Floats can give different results on different CPUs (fused multiply-add on arm64), which would break byte-identical replay (FR-TRC-08).
- Events: `Arrive`, `Cancel`, `Wake`. Actions: `Started`, `Token`, `Finished(usage)`, `Failed(kind)`, `WakeAt(t)`.

Formulas, to be documented in ADR-0001:

| Quantity | Rule |
|---|---|
| Prompt tokens | Σ over messages of (4 + Σ over words of ⌈len(word) ÷ 4⌉). This is the mock's own tokenizer, deliberately different from the gateway's estimate, so FR-TOK-05 has a real error to measure. |
| Completion tokens | The body field `mock.completion_tokens` if present (P0-Q7). Otherwise seeded uniform in [`completion_min`, `completion_max`]. Then capped by `max_tokens`. |
| Admission | If running < `max_concurrent_decodes`, start. Otherwise wait in FIFO order (reported as "waiting"). |
| Time to first token, from start | `ttft_base + ttft_per_prompt_token × prompt_tokens` (+ the slow-start extra if that fault hits). Observed TTFT also includes the wait. |
| Gap between tokens (µs) | `1,000,000 × (1000 + slowdown_permille × (running − 1)) ÷ (decode_tps × 1000)`, rounded down, using the running count at each token. |
| KV-cache use (‰) | `min(1000, 1000 × Σ_running(prompt + generated) ÷ kv_capacity_tokens)`, unless an override is set. |

**Determinism (FR-MCK-05):**
- Each request gets its own PRNG: PCG seeded with `(seed, fnv64a(request body))`.
- The same seed and body always give the same tokens, chunk boundaries, usage and fault decisions, whatever the arrival order or concurrency.
- Tokens are drawn from a fixed embedded word list.

### 5.6 Mock backend server (`internal/mockbackend`, `cmd/mockbackend`) **(+)**

| Endpoint | Behavior |
|---|---|
| `POST /v1/chat/completions` | Stream and non-stream. One token per SSE chunk, flushed at once. With `stream_options.include_usage`, a final usage chunk (`choices: []`), then `data: [DONE]` (FR-MCK-06). Non-stream returns the full response with usage after the full duration. Errors use the OpenAI format. |
| `GET /v1/models` | Lists the configured model names. |
| `GET /health` | 200, or 503 during an outage. |
| `GET /metrics` | vLLM-style `vllm:num_requests_running`, `vllm:num_requests_waiting`, `vllm:kv_cache_usage_perc` (label `model_name`). Plus `mock_active_streams`, `mock_cancelled_total`, `mock_faults_total{kind}`, `mock_slow_client_total`. |
| `GET` / `PUT /_mock/config` | Read or change timing and fault settings at runtime, validated. Phase 4 tests and the demo need to raise KV-cache use or kill a backend under load without restarting it. |

- **Client disconnect:** the request context ends, which sends a `Cancel` event and frees the slot.
- **Slow readers:** each stream has a bounded buffer of 64 chunks. If it fills, the stream is cancelled and counted, so the engine never blocks on one client.

Settings (env `MOCK_*` or flag; defaults are starting points):

| Setting | Default | Setting | Default |
|---|---|---|---|
| `seed` | 1 | `kv_capacity_tokens` | 65,536 |
| `models` | `mock-model` | `completion_min` / `completion_max` | 50 / 400 |
| `ttft_base_ms` | 150 | `error_rate_permille` | 0 |
| `ttft_per_prompt_token_us` | 200 | `slow_start_rate_permille` / `slow_start_extra_ms` | 0 / 2,000 |
| `decode_tps` | 50 | `crash_rate_permille` / `crash_after_tokens` | 0 / 20 |
| `max_concurrent_decodes` | 16 | `outage` | false |
| `slowdown_permille` | 50 | `omit_usage` / `kv_override_permille` | false / unset |

Faults (FR-MCK-04):

| Fault | Behavior |
|---|---|
| Error | HTTP 500 before any byte is sent. |
| Slow start | The extra delay is added to TTFT. |
| Crash | After N content chunks, the connection is aborted with no usage chunk and no `[DONE]`. This gives Phase 4 a real mid-stream failure. |
| Outage | Every request gets 503 at once; `/health` returns 503. |
| Omit usage | No usage chunk. Used later to test the tokenizer fallback (FR-EDG-09). |

Every fault decision comes from the seeded per-request PRNG, so faults are reproducible too.

### 5.7 Purity check (`internal/archtest`) **(+)**

A Go test, so it runs in `go test ./...` both locally and in CI.

- **Pure packages:** `internal/sched`, `internal/limiter`, `internal/backendmodel`.
- **Banned anywhere in their dependency tree** (checked with `go list -deps`): `net`, `net/http`, `database/sql`, `github.com/jackc/pgx/...`, and Flowgate's `edge`, `record`, `config` and `platform` packages.
- **Banned as direct imports:** `os`, `syscall`, `log`, `log/slog`. These can't be banned from the whole dependency tree, because `fmt` itself imports `os`.
- **Banned calls**, found by reading the source (`go/ast`): `time.Now`, `time.Since`, `time.Until`, `time.Sleep`, `time.After`, `time.Tick`, `time.NewTimer`, `time.NewTicker`, the package-level `math/rand` and `math/rand/v2` functions, and `crypto/rand`.
- **Allowed:** `time.Duration` and `rand.New` with an explicit seed.
- **Testing the check itself:** fixture packages in `testdata/archtest/violations/` each contain one violation, and the test asserts each one is caught. This proves the check works while `sched` and `limiter` are still empty.
- **Not covered:** map iteration order can't be checked this way. The determinism tests from Phase 3 (INV-7) cover it.

### 5.8 Docker and Compose (NFR-12, Phase 0 subset)

One multi-stage `Dockerfile` with targets `flowgate` and `mockbackend`: `CGO_ENABLED=0`, running on distroless static as non-root. Image tags are pinned to exact versions when written.

| Service | Details |
|---|---|
| `postgres` | 16, `pg_isready` health check, named volume, host port **127.0.0.1:25432** (override with `PG_HOST_PORT`) |
| `migrate` | One-shot `flowgate migrate up`, after `postgres` is healthy |
| `flowgate` | After `migrate` completes, port 8080, health check via `flowgate healthcheck` |
| `mock-a` | Port 9001, seed 1, default profile |
| `mock-b` | Port 9002, seed 2, slower profile |
| `prometheus` | Port 9090, scrapes `flowgate`, `mock-a` and `mock-b` every 5 s |

The dashboard joins in Phase 6.

### 5.9 CI (NFR-13)

GitHub Actions on `ubuntu-latest`, with the Go version taken from `go.mod`:

| Job | Steps |
|---|---|
| `lint` | `golangci-lint` v2: `govet`, `staticcheck`, `errcheck`, `ineffassign`, `unused`, plus the `gofmt` and `goimports` formatters |
| `test` | `go test -race -count=1 ./...` (includes `archtest`) with a coverage profile. The 90% gate for `internal/sched` and `internal/limiter` is wired now but only enforced from Phase 3, since they have no code yet. `FLOWGATE_REQUIRE_DOCKER=1` turns "Docker missing, skipping" into a failure. |
| `smoke` | `docker compose up -d --wait`, then the smoke script, then `docker compose down -v` |
| `test-windows` | Optional (P0-Q4) |

Make targets: `test`, `lint`, `smoke`, `up`, `down`, `migrate`, `cover`. Each is one plain command, with no shell tricks.

---

## 6. Tables

**Phase 0 creates no domain tables.** The only things in the database are:

- `goose_db_version`, managed by goose.
- `00001_baseline.sql`, a no-op that gives the runner, its test and `/readyz` a real schema version.

The first real tables arrive in Phase 2: `tenant`, `api_key`, `model_alias`, `price_entry`, `request_record`.

---

## 7. Tests

`backendmodel` tests are written first (spec 16.1).

| ID | Test | Kind | Covers |
|---|---|---|---|
| T0-01 | TTFT matches the formula exactly (virtual clock) | unit | FR-MCK-02 |
| T0-02 | Decode timing exact in µs: one stream, then c streams with slowdown | unit | FR-MCK-02 |
| T0-03 | Above `max_concurrent_decodes`, requests wait, the waiting count is right, start order is FIFO | unit | FR-MCK-02, FR-MCK-03 |
| T0-04 | KV-cache use follows running tokens; the override wins | unit | FR-MCK-03 |
| T0-05 | Same seed and body: byte-identical SSE twice (fake clock, golden file). Different seed: different output. Shuffled arrival order: same per-request output. | unit + golden | FR-MCK-05 |
| T0-06 | Faults: error count over 10,000 distinct bodies equals the golden value and is within ±1% of the rate; crash after exactly N chunks with no `[DONE]`; slow start adds exactly the extra delay; outage gives 503 and `/health` 503; omit_usage | unit + HTTP | FR-MCK-04 |
| T0-07 | SSE contract: every chunk parses as `chat.completion.chunk`, one token per chunk, usage matches emitted tokens, `[DONE]` last, non-stream response shape correct | HTTP (`httptest`) | FR-MCK-01, FR-MCK-06 |
| T0-08 | The official `openai-go` SDK streams and non-streams against the mock | HTTP | FR-MCK-01 |
| T0-09 | Client disconnect: `mock_active_streams` returns to 0 within 100 ms and the freed slot starts a waiting request | HTTP | Hook for Phase 1 (FR-EDG-07) |
| T0-10 | Real time: 100 tokens at 100 tok/s arrive in 1.0 s ± 10%, measured from the first token to the last, so TTFT is excluded. The p50/p99 gap between chunks is recorded in `benchmarks.md`. Skipped with `-short`. | integration | Acceptance: configured rate |
| T0-11 | `/metrics` gauges match the model state | HTTP | FR-MCK-03 |
| T0-12 | `PUT /_mock/config` validates and applies | HTTP | FR-MCK-04 |
| T0-13 | Bootstrap config: defaults, env/flag precedence, all errors reported together, warning for unknown variables | unit | 5.1 |
| T0-14 | Migration runner on real Postgres (testcontainers): `up` from empty, a second `up` does nothing, `status` shows the version | integration | Migration runner |
| T0-15 | `/healthz` returns 200. `/readyz` returns 200 with `postgres: unreachable` when the DB is down. | HTTP | FR-CFG-04 groundwork |
| T0-16 | Pure packages pass the check; every fixture violation is caught | unit | 14.2, 16.2 |
| T0-17 | Compose smoke: all services healthy, a mock stream through `curl`, all Prometheus targets up | CI job | NFR-12 |

---

## 8. Acceptance checks and their evidence

| Spec acceptance check | Evidence |
|---|---|
| `docker compose up` starts all services | T0-17, in the CI `smoke` job and `make smoke` |
| The mock streams at the configured rate | T0-02 (exact, virtual clock) and T0-10 (real time). Numbers go in `docs/benchmarks.md` with the date and command. |
| A fixed seed gives identical output twice | T0-05 |
| CI runs lint, tests and the forbidden-import check | `lint` and `test` jobs (T0-16 runs inside `test`), green on the first push |

---

## 9. Commit sequence

1. `chore: init repo, requirements v1.1, CLAUDE.md`
2. `chore: go module, layout placeholders, gitattributes`
3. `feat(platform): bootstrap config and structured logging (NFR-11)`
4. `test(archtest): purity and forbidden-import check` (sections 14.2, 16.2)
5. `test(backendmodel): timing, contention and determinism tests (FR-MCK-02, FR-MCK-05)`
6. `feat(backendmodel): latency and contention model (FR-MCK-02, FR-MCK-03, FR-MCK-05)`
7. `feat(mockbackend): OpenAI chat API with SSE and usage (FR-MCK-01, FR-MCK-06)`
8. `feat(mockbackend): vLLM-style metrics, faults, runtime config (FR-MCK-03, FR-MCK-04)`
9. `feat(flowgate): serve, health endpoints, migration runner`
10. `chore: Dockerfile and docker compose (NFR-12)`
11. `ci: lint, race tests, purity check, compose smoke (NFR-13)`
12. `docs: ADR-0001 to ADR-0003, benchmarks, README stub`

---

## 10. Open questions (answer before coding)

| ID | Question | Recommendation |
|---|---|---|
| P0-Q1 | Go module path, and is there a GitHub repo for CI? The acceptance checks need CI to actually run. | `github.com/0xuntamed/flowgate` (from your git user name). A private repo is fine. |
| P0-Q2 | `make` isn't installed. Keep the `Makefile` (spec 14.2) or switch to a cross-platform task runner? | Keep the `Makefile` with one-command targets, run with the `mingw32-make` that comes with WinLibs `gcc`. The Go and Docker commands also work when typed directly. |
| P0-Q3 | Approve the layout additions: `internal/backendmodel` (pure, added to the purity rules), `internal/mockbackend`, `internal/archtest`, the `internal/platform/config` name, `deploy/`, `docs/plans/`? | Approve. `backendmodel` is the key one: it makes the mock and the replay model the same code. |
| P0-Q4 | Add a Windows CI job next to Linux? | Yes, tests only (no compose). It catches Windows-only problems on the machine you actually use. |
| P0-Q5 | Which vLLM version's metric names should the mock copy? (Related to spec Q-1.) | Current names (`vllm:kv_cache_usage_perc`). Also export the older `vllm:gpu_cache_usage_perc` if the real backend turns out to be an older vLLM. |
| P0-Q6 | `/readyz` stays 200 when Postgres is down (FR-CFG-04). OK? | Yes. The body still shows the DB state for people and alerts. |
| P0-Q7 | Tests and loadgen control completion length with a body field `mock.completion_tokens`. It reaches the mock untouched through the gateway (FR-EDG-13) and is ignored by real backends. OK? | Yes. Otherwise loadgen can't shape traffic exactly. |
