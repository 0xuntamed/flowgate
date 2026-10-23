-- Phase 3: each tenant's quotas (spec section 6 QUOTA_POLICY, FR-QUO-01 to
-- 04 and 09, FR-TOK-02; plan docs/plans/phase-3.md section 5). NULL limits
-- mean unlimited. Phase 4 moves this into config versions.

-- +goose Up

CREATE TABLE quota_policy (
    tenant_id          uuid PRIMARY KEY REFERENCES tenant (id),
    tokens_per_minute  bigint CHECK (tokens_per_minute > 0),
    burst_tokens       bigint CHECK (burst_tokens > 0 AND burst_tokens <= 1000000000000),
    daily_token_cap    bigint CHECK (daily_token_cap > 0),
    max_concurrent     int    CHECK (max_concurrent > 0),
    max_queue_depth    int    NOT NULL DEFAULT 1000  CHECK (max_queue_depth > 0),
    queue_timeout_ms   int    NOT NULL DEFAULT 30000 CHECK (queue_timeout_ms > 0),
    default_max_tokens int    NOT NULL DEFAULT 1024  CHECK (default_max_tokens > 0),
    max_tokens_limit   int    CHECK (max_tokens_limit > 0),
    updated_at         timestamptz NOT NULL DEFAULT now(),
    CHECK ((tokens_per_minute IS NULL) = (burst_tokens IS NULL))
);

-- Existing tenants get the defaults.
INSERT INTO quota_policy (tenant_id) SELECT id FROM tenant;

-- +goose Down

DROP TABLE quota_policy;
