# Flowgate

Flowgate is a multi-tenant gateway in front of LLM backends (vLLM, llama.cpp, hosted APIs). Applications call it with the OpenAI API. It decides who runs, when and where: fair sharing between tenants, token quotas, cost per tenant, canary routing, and replay of real traffic against a new policy before it ships.

**Status:** Phase 1 of 7. The gateway proxies the OpenAI chat API, streaming and not, to one static backend. Tenants, quotas and the scheduler come next. The source of truth is [docs/requirements.md](docs/requirements.md).

## Run the stack

Needs Docker with Compose.

```bash
docker compose up -d --build --wait
```

| Service | URL |
|---|---|
| Gateway: OpenAI API (model `chat-large`) | http://localhost:8080/v1 |
| Gateway health, readiness, metrics | http://localhost:8080/healthz, `/readyz`, `/metrics` |
| Mock backend A (`model-v1`) | http://localhost:9001 |
| Mock backend B (`model-v2`, slower) | http://localhost:9002 |
| Prometheus | http://localhost:9090 |
| Postgres | `127.0.0.1:25432` (user, password and database are all `flowgate`); set `PG_HOST_PORT` to change the port |

Stream a completion through the gateway. Any OpenAI client works with only the base URL changed to `http://localhost:8080/v1`:

```bash
curl -N http://localhost:8080/v1/chat/completions -d '{"model":"chat-large","messages":[{"role":"user","content":"hi"}],"stream":true}'
```

The mocks also answer directly, under their own model names (`model-v1` on port 9001, `model-v2` on 9002).

Change a mock's timing or faults while it runs (see `internal/mockbackend/settings.go` for every setting):

```bash
curl -X PUT http://localhost:9001/_mock/config -d '{"kv_override_permille":950,"error_rate_permille":100}'
```

Stop the stack and delete its data with `docker compose down -v`.

## Develop

You need Go 1.26 and Docker. Tests run with `-race`, which needs cgo and a C compiler; on Windows, install MinGW-w64 gcc (for example WinLibs).

| Task | Command |
|---|---|
| Test | `go test -race ./...` |
| Lint | `golangci-lint run` (v2) |
| Coverage gate | `bash scripts/covergate.sh 90 ./internal/sched ./internal/limiter` |
| Smoke test the stack | `go test -tags smoke ./internal/smoketest` |
| Official Python client against the stack | `pip install -r scripts/requirements-sdk.txt`, then `python scripts/sdk_check.py` |
| Load test | `go run ./cmd/loadgen -concurrency 100 -duration 30s -scrape http://localhost:8080/metrics` |

The same tasks exist as `make` targets (`mingw32-make` on Windows).

Postgres tests start a container with testcontainers, and skip if Docker is not running. CI sets `FLOWGATE_REQUIRE_DOCKER=1`, so they fail there instead of skipping.

## Docs

- [Requirements and design](docs/requirements.md)
- [Phase plans](docs/plans/)
- [Decisions (ADRs)](docs/decisions/)
- [Benchmarks](docs/benchmarks.md)
