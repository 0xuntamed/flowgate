-- Phase 2: tenants, API keys, model aliases, prices and the usage ledger
-- (spec section 6; plan docs/plans/phase-2.md section 5). IDs are UUIDv7,
-- made by the gateway.

-- +goose Up

CREATE TABLE tenant (
    id             uuid PRIMARY KEY,
    name           text NOT NULL UNIQUE,
    weight         int  NOT NULL DEFAULT 1 CHECK (weight >= 1),
    priority_class text NOT NULL DEFAULT 'normal' CHECK (priority_class IN ('high', 'normal', 'low')),
    allowed_models text[] NOT NULL DEFAULT '{}', -- empty: every alias (FR-TEN-05)
    created_at     timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE api_key (
    id         uuid PRIMARY KEY,
    tenant_id  uuid NOT NULL REFERENCES tenant (id),
    key_hash   bytea NOT NULL UNIQUE CHECK (length(key_hash) = 32), -- SHA-256 of the full key
    prefix     text NOT NULL,
    name       text NOT NULL DEFAULT '',
    created_at timestamptz NOT NULL DEFAULT now(),
    revoked_at timestamptz
);
CREATE INDEX api_key_tenant ON api_key (tenant_id);

CREATE TABLE model_alias (
    id                    uuid PRIMARY KEY,
    name                  text NOT NULL UNIQUE,
    backend_model         text NOT NULL,
    chars_per_token_milli int  NOT NULL DEFAULT 4000 CHECK (chars_per_token_milli > 0),
    created_at            timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE price_entry (
    id                        uuid PRIMARY KEY,
    model_alias_id            uuid NOT NULL REFERENCES model_alias (id),
    input_pico_usd_per_token  bigint NOT NULL CHECK (input_pico_usd_per_token >= 0),
    output_pico_usd_per_token bigint NOT NULL CHECK (output_pico_usd_per_token >= 0),
    effective_from            timestamptz NOT NULL,
    created_at                timestamptz NOT NULL DEFAULT now(),
    UNIQUE (model_alias_id, effective_from)
);

-- Price entries are append-only (MR-4): a new price is a new row.
-- +goose StatementBegin
CREATE FUNCTION price_entry_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'price entries are append-only (MR-4)';
END;
$$;
-- +goose StatementEnd
CREATE TRIGGER price_entry_append_only BEFORE UPDATE OR DELETE ON price_entry
    FOR EACH ROW EXECUTE FUNCTION price_entry_append_only();

-- One row per authenticated request (FR-LED-01). The primary key makes
-- repeated writes harmless (FR-LED-02).
CREATE TABLE request_record (
    tenant_id         uuid NOT NULL REFERENCES tenant (id),
    request_id        uuid NOT NULL,
    client_request_id text,
    model_alias       text NOT NULL,
    backend           text,     -- becomes backend_id when Phase 4 adds backends
    backend_model     text,
    config_version    int,      -- set from Phase 4
    stream            bool NOT NULL,
    status_code       smallint NOT NULL,
    outcome           text NOT NULL CHECK (outcome IN ('completed', 'cancelled', 'failed', 'failed_midstream',
                                                      'rejected_invalid', 'rejected_quota', 'rejected_capacity', 'shed')),
    error_code        text,
    prompt_tokens     int,
    completion_tokens int,
    usage_estimated   bool NOT NULL DEFAULT false,
    cost_pico_usd     bigint,   -- NULL: no price for the alias
    arrived_at        timestamptz NOT NULL,
    queue_wait_ms     int NOT NULL DEFAULT 0,
    ttft_ms           int,
    total_ms          int NOT NULL,
    PRIMARY KEY (tenant_id, request_id)
);
CREATE INDEX request_record_tenant_time ON request_record (tenant_id, arrived_at);
CREATE INDEX request_record_time ON request_record (arrived_at);

-- +goose Down

DROP TABLE request_record;
DROP TRIGGER price_entry_append_only ON price_entry;
DROP FUNCTION price_entry_append_only();
DROP TABLE price_entry;
DROP TABLE model_alias;
DROP TABLE api_key;
DROP TABLE tenant;
