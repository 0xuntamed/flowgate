# Flowgate

Flowgate is a multi-tenant gateway in front of LLM backends (vLLM, llama.cpp, hosted APIs). Applications call it with the OpenAI API. It decides who runs, when and where: fair sharing between tenants, token quotas, cost per tenant, canary routing, and replay of real traffic against a new policy before it ships.

**Status:** Phase 0 of 7. The foundation and the mock backend are in place; the gateway does not proxy requests yet. The source of truth is [docs/requirements.md](docs/requirements.md).

## Run the stack

Needs Docker with Compose.

```bash
docker compose up -d --build --wait
```

| Service | URL |
|---|---|
| Gateway health, readiness, metrics | http://localhost:8080/healthz, `/readyz`, `/metrics` |
| Mock backend A (`model-v1`) | http://localhost:9001 |
| Mock backend B (`model-v2`, slower) | http://localhost:9002 |
| Prometheus | http://localhost:9090 |
| Postgres | `127.0.0.1:25432` (user, password and database are all `flowgate`); set `PG_HOST_PORT` to change the port |

Stream a completion from a mock:

```bash
curl -N http://localhost:9001/v1/chat/completions -d '{"model":"model-v1","messages":[{"role":"user","content":"hi"}],"stream":true,"stream_options":{"include_usage":true}}'
```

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

The same tasks exist as `make` targets (`mingw32-make` on Windows).

Postgres tests start a container with testcontainers, and skip if Docker is not running. CI sets `FLOWGATE_REQUIRE_DOCKER=1`, so they fail there instead of skipping.

## Docs

- [Requirements and design](docs/requirements.md)
- [Phase plans](docs/plans/)
- [Decisions (ADRs)](docs/decisions/)
- [Benchmarks](docs/benchmarks.md)
