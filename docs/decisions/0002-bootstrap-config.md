# ADR-0002: Bootstrap settings come from environment variables and flags

**Status:** accepted, 2026-10-22 (Phase 0)

## Context

Each binary needs a few process settings before it can do anything: listen address, database URL, log level, and the mock's timing and fault settings. These are not policy. Tenants, quotas and routes live in versioned config snapshots in Postgres (`internal/config`, FR-CFG-01).

## Decision

`internal/platform/config` loads a tagged Go struct.

- **Precedence:** defaults (`default:"..."`), then environment variables (`FLOWGATE_*` for the gateway, `MOCK_*` for the mock), then flags. The flag name is the env name in lower case with dashes: `FLOWGATE_LISTEN_ADDR` becomes `-listen-addr`.
- **Errors:** every bad value and every validation problem is reported at once, and the process exits with code 2.
- **Typos:** an environment variable that carries the prefix but matches no setting logs a warning.
- **No config file format in Phase 0,** so there's no YAML dependency. Compose, CI and tests set environment variables.

## Consequences

- **Compose and twelve-factor friendly.** Every setting can be set in Compose or a container platform without mounting files.
- **Two "config" packages.** `internal/platform/config` is the bootstrap loader; `internal/config` is the policy snapshot package (Phase 4). The purity check bans both from the pure packages.
- **The mock can change at runtime.** Its settings can also be changed with `PUT /_mock/config`, which reuses the same struct and validation.
