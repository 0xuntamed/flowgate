-- Baseline. Phase 0 has no domain tables: this migration only marks schema
-- version 1, so the runner, its tests and /readyz have a real version to
-- report. The first tables arrive in Phase 2.

-- +goose Up

-- +goose Down
