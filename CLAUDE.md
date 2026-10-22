# Flowgate

The source of truth is `docs/requirements.md`. Follow section 16.
Work one phase at a time. Current phase: 2. The plan is in `docs/plans/`.
Keep `internal/sched`, `internal/limiter` and `internal/backendmodel` pure.
Dev: Windows + MinGW-w64 gcc + Docker Desktop. Always test with `-race`. Linux CI is the final authority.
Commands are in README.md (Develop). Record every measured number in `docs/benchmarks.md`.
