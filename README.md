# Flowgate

Flowgate is a multi-tenant gateway in front of LLM backends (vLLM, llama.cpp, hosted APIs). Applications call it with the OpenAI API. It decides who runs, when and where: fair sharing between tenants, token quotas, cost per tenant, canary routing, and replay of real traffic against a new policy before it ships.

**Status:** Phase 3 of 7. The gateway authenticates tenants with API keys, enforces each tenant's token quotas, and schedules requests fairly between tenants: weighted deficit round robin within strict priority classes. It proxies the OpenAI chat API (streaming and not) to one static backend, and records every request with its tokens and cost in a usage ledger. Routing across backend pools comes next. The source of truth is [docs/requirements.md](docs/requirements.md).

## Run the stack

Needs Docker with Compose.

```bash
docker compose up -d --build --wait
```

| Service | URL |
|---|---|
| Gateway: OpenAI API | http://localhost:8080/v1 |
| Gateway: admin API (dev-only admin key `fga_dev_only_not_for_production`) | http://localhost:8080/admin/v1 |
| Gateway health, readiness, metrics | http://localhost:8080/healthz, `/readyz`, `/metrics` |
| Mock backend A (`model-v1`) | http://localhost:9001 |
| Mock backend B (`model-v2`, slower) | http://localhost:9002 |
| Prometheus | http://localhost:9090 |
| Postgres | `127.0.0.1:25432` (user, password and database are all `flowgate`); set `PG_HOST_PORT` to change the port |

First set up a model alias, its price, a tenant and a key through the admin API. These use the stack's dev-only admin key; make your own with `flowgate admin-key`.

```bash
curl -H "Authorization: Bearer fga_dev_only_not_for_production" -d '{"name":"chat-large","backend_model":"model-v1"}' http://localhost:8080/admin/v1/model-aliases
```

```bash
curl -H "Authorization: Bearer fga_dev_only_not_for_production" -d '{"model":"chat-large","input_pico_usd_per_token":500000,"output_pico_usd_per_token":1500000}' http://localhost:8080/admin/v1/prices
```

```bash
curl -H "Authorization: Bearer fga_dev_only_not_for_production" -d '{"name":"team-a"}' http://localhost:8080/admin/v1/tenants
```

Then create a key with the tenant's `id` from that response. The key is shown only in this response:

```bash
curl -H "Authorization: Bearer fga_dev_only_not_for_production" -d '{"name":"laptop"}' http://localhost:8080/admin/v1/tenants/<tenant-id>/keys
```

Stream a completion through the gateway with that key. Any OpenAI client works with only the base URL and API key changed:

```bash
curl -N -H "Authorization: Bearer <key>" http://localhost:8080/v1/chat/completions -d '{"model":"chat-large","messages":[{"role":"user","content":"hi"}],"stream":true}'
```

See what each tenant used and spent (prices are in pico-USD per token; costs come back as decimal strings):

```bash
curl -H "Authorization: Bearer fga_dev_only_not_for_production" "http://localhost:8080/admin/v1/usage?group_by=tenant,model"
```

Give the tenant quotas. Fields left out take the defaults: no token limits, a 1,000-deep queue, a 30 s queue timeout, and 1,024 tokens reserved when a request sets no `max_tokens`. `tokens_per_minute` and `burst_tokens` go together:

```bash
curl -X PUT -H "Authorization: Bearer fga_dev_only_not_for_production" -d '{"tokens_per_minute":60000,"burst_tokens":20000,"daily_token_cap":5000000,"max_concurrent":8}' http://localhost:8080/admin/v1/tenants/<tenant-id>/quota
```

Each request reserves its prompt estimate plus its `max_tokens` (or the tenant's default, capped at `max_tokens_limit`), and settles to the real tokens when it ends. A request over the tenant's `max_concurrent` waits in the tenant's queue. Refusals use these codes:

| Status | `error.code` | Meaning | `Retry-After` |
|---|---|---|---|
| 429 | `rate_limit_exceeded` | The token bucket can't cover the reservation yet | When it will |
| 429 | `daily_quota_exceeded` | The daily token cap is used up | Until 00:00 UTC |
| 429 | `request_exceeds_quota_capacity` | The reservation is larger than the bucket; lower `max_tokens` | None |
| 503 | `queue_full` | The tenant's queue is at `max_queue_depth` | 1 s |
| 503 | `queue_timeout` | The request waited `queue_timeout_ms` in the queue | 1 s |
| 503 | `ledger_backpressure` | The usage ledger is behind | 1 s |

Responses carry `X-Flowgate-Queue-Ms`, the time the request waited for its turn.

The mocks also answer directly, under their own model names (`model-v1` on port 9001, `model-v2` on 9002).

Change a mock's timing or faults while it runs (see `internal/mockbackend/settings.go` for every setting):

```bash
curl -X PUT http://localhost:9001/_mock/config -d '{"kv_override_permille":950,"error_rate_permille":100}'
```

Stop the stack and delete its data with `docker compose down -v`.

### Scheduler settings

These are environment variables until Phase 4 moves them into config snapshots; changing one needs a restart. `flowgate serve -h` lists every setting.

| Variable | Default | Meaning |
|---|---|---|
| `FLOWGATE_SCHED_POLICY` | `drr` | `drr` shares the backend fairly by tenant weight; `fifo` serves in arrival order (the baseline) |
| `FLOWGATE_SCHED_QUANTUM` | `256` | DRR quantum, in tokens per unit of weight. Keep it near a typical request's reservation: a tenant can take a quantum's worth of slots in a row |
| `FLOWGATE_SCHED_AGING_AFTER` | `10s` | A queued request moves up one priority class per this much time its tenant goes unserved; `0` turns aging off |
| `FLOWGATE_POOL_MAX_INFLIGHT` | `512` | Requests the backend runs at once; the rest wait in their tenants' queues |
| `FLOWGATE_ADMISSION_BUFFER` | `4096` | Events waiting for the scheduler's goroutine before senders wait |

Buckets live in the gateway's memory: a restart refills them, and the daily caps start again from the ledger's tokens for the day. Run one instance; several would each enforce the full quota.

## Develop

You need Go 1.26 and Docker. Tests run with `-race`, which needs cgo and a C compiler; on Windows, install MinGW-w64 gcc (for example WinLibs).

| Task | Command |
|---|---|
| Test | `go test -race ./...` |
| Lint | `golangci-lint run` (v2) |
| Coverage gate | `bash scripts/covergate.sh 90 ./internal/sched ./internal/limiter` |
| Smoke test the stack | `go test -tags smoke ./internal/smoketest` |
| Official Python client against the stack | `pip install -r scripts/requirements-sdk.txt`, then `python scripts/sdk_check.py` |
| Crash test (kills a gateway under load) | `go test -tags crash -v ./internal/crashtest` |
| Load test | `go run ./cmd/loadgen -api-key <key> -concurrency 100 -duration 30s -scrape http://localhost:8080/metrics` |

The same tasks exist as `make` targets (`mingw32-make` on Windows).

Postgres tests start a container with testcontainers, and skip if Docker is not running. CI sets `FLOWGATE_REQUIRE_DOCKER=1`, so they fail there instead of skipping.

## Docs

- [Requirements and design](docs/requirements.md)
- [Phase plans](docs/plans/)
- [Decisions (ADRs)](docs/decisions/)
- [Benchmarks](docs/benchmarks.md)
