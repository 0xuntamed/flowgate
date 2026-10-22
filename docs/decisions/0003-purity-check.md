# ADR-0003: The purity check is a Go test, not linter configuration

**Status:** accepted, 2026-10-22 (Phase 0)
**Requirements:** spec 14.2 rule, 16.2 hard rules, INV-7

## Context

`internal/sched`, `internal/limiter` and `internal/backendmodel` must stay pure: no I/O, no networking or database packages, no wall clock and no unseeded randomness. The spec asks for a CI check.

golangci-lint's `depguard` and `forbidigo` could cover part of this, but they have gaps:

- **Direct imports only.** `depguard` checks direct imports only. A helper package that pulls in `net/http` would pass it.
- **No per-path patterns.** `forbidigo` has no per-path patterns, so `time.Now` would need a separate exclusion rule for every other package.

## Decision

`internal/archtest/arch_test.go` runs as part of `go test ./...`:

- **Banned anywhere in the dependency tree,** read with `go list -json`: `net/...`, `database/sql`, `github.com/jackc/pgx/...`, and Flowgate's `edge`, `record`, `config` and `platform` packages.
- **Banned as direct imports:** `os`, `syscall`, `log`, `log/slog`, `crypto/rand`, `math/rand`. These can't be banned from the whole tree, because `fmt` imports `os`.
- **Banned calls,** found by reading the source with `go/ast` and resolving import aliases: `time.Now`, `Since`, `Until`, `Sleep`, `After`, `AfterFunc`, `Tick`, `NewTimer` and `NewTicker`, and every `math/rand/v2` function except the seeded constructors and types.
- **Self-test.** Fixture packages in `testdata/archtest/` each contain one violation, and the test asserts each one is caught.

## Consequences

- **Runs everywhere.** The check runs locally and in CI with no extra tool.
- **Not covered: map iteration order.** It can't be checked statically. The determinism tests (INV-7, from Phase 3) cover it.
- **Not covered: shadowing.** A local variable that shadows the `time` import could cause a false positive. That's acceptable.
- **Not covered: test files.** `_test.go` files are not checked. Tests may use real time and `math/rand`.
