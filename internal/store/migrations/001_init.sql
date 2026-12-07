CREATE TABLE IF NOT EXISTS schema_migrations (version text PRIMARY KEY);

CREATE TABLE IF NOT EXISTS api_keys (
    keyid         text PRIMARY KEY,
    secret_sha256 bytea       NOT NULL,
    project       text        NOT NULL,
    providers     text[]      NOT NULL DEFAULT '{}',
    note          text        NOT NULL DEFAULT '',
    created_at    timestamptz NOT NULL DEFAULT now(),
    expires_at    timestamptz,
    revoked_at    timestamptz,
    last_used_at  timestamptz
);

CREATE TABLE IF NOT EXISTS calls (
    id                   uuid        NOT NULL,
    ts                   timestamptz NOT NULL,
    keyid                text        NOT NULL,
    provider             text        NOT NULL,
    surface              text        NOT NULL,
    stream               boolean     NOT NULL,
    model                text        NOT NULL DEFAULT '',
    request_bytes        bigint      NOT NULL DEFAULT 0,
    http_status          int         NOT NULL DEFAULT 0,
    outcome              text        NOT NULL,
    error_class          text        NOT NULL DEFAULT '',
    finish_reason        text        NOT NULL DEFAULT '',
    upstream_provider    text        NOT NULL DEFAULT '',
    generation_id        text        NOT NULL DEFAULT '',
    native_finish_reason text        NOT NULL DEFAULT '',
    ttfb_ms              bigint,
    ttft_ms              bigint,
    total_ms             bigint      NOT NULL DEFAULT 0,
    stream_ms            bigint,
    prompt_tokens        bigint,
    completion_tokens    bigint,
    reasoning_tokens     bigint,
    cached_tokens        bigint,
    cost_reported        double precision,
    cost_currency        text        NOT NULL DEFAULT 'unknown',
    PRIMARY KEY (id, ts)
) PARTITION BY RANGE (ts);

CREATE INDEX IF NOT EXISTS calls_provider_ts ON calls (provider, ts DESC);
CREATE INDEX IF NOT EXISTS calls_keyid_ts    ON calls (keyid, ts DESC);
CREATE INDEX IF NOT EXISTS calls_outcome_ts  ON calls (outcome, ts DESC);
CREATE INDEX IF NOT EXISTS calls_model_ts    ON calls (model, ts DESC);
