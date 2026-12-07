CREATE TABLE call_route_enrichments (
    call_id                          uuid        NOT NULL,
    call_ts                          timestamptz NOT NULL,
    router                           text        NOT NULL,
    lookup_generation_id             text        NOT NULL,
    lookup_id_source                  text        NOT NULL,
    lookup_source                     text        NOT NULL,
    lookup_version                    smallint    NOT NULL,
    status                            text        NOT NULL DEFAULT 'pending',
    claim_token                       uuid,
    lease_until                       timestamptz,
    resolved_upstream_provider        text,
    resolved_response_model           text,
    resolved_native_finish_reason     text,
    resolved_prompt_tokens            bigint,
    resolved_completion_tokens        bigint,
    resolved_reasoning_tokens         bigint,
    resolved_cached_tokens            bigint,
    resolved_cost                     double precision,
    resolved_cost_currency            text,
    reported_attempt_count            int,
    attempt_epoch                     int         NOT NULL DEFAULT 0,
    epoch_try_count                   int         NOT NULL DEFAULT 0,
    total_try_count                   bigint      NOT NULL DEFAULT 0,
    epoch_started_at                  timestamptz,
    next_attempt_at                   timestamptz NOT NULL DEFAULT now(),
    last_attempt_at                   timestamptz,
    completed_at                      timestamptz,
    last_error_class                  text,
    created_at                        timestamptz NOT NULL DEFAULT now(),
    updated_at                        timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (call_id, call_ts),
    CHECK (router IN ('openrouter', 'polzaai', 'alltokens')),
    CHECK (octet_length(lookup_generation_id) BETWEEN 1 AND 255),
    CHECK (lookup_id_source IN ('response_header', 'response_body')),
    CHECK (
        (router = 'openrouter' AND lookup_source = 'openrouter_generation') OR
        (router = 'polzaai' AND lookup_source = 'polza_generation_history') OR
        (router = 'alltokens' AND lookup_source = 'alltokens_route_explain')
    ),
    CHECK (lookup_version > 0),
    CHECK (status IN ('pending', 'in_progress', 'retry', 'complete', 'terminal')),
    CHECK (
        (status = 'in_progress' AND claim_token IS NOT NULL AND lease_until IS NOT NULL) OR
        (status <> 'in_progress' AND claim_token IS NULL AND lease_until IS NULL)
    ),
    CHECK (
        status <> 'complete' OR
        (resolved_upstream_provider IS NOT NULL AND octet_length(resolved_upstream_provider) BETWEEN 1 AND 255)
    ),
    CHECK ((status = 'complete') = (completed_at IS NOT NULL)),
    CHECK (resolved_response_model IS NULL OR octet_length(resolved_response_model) BETWEEN 1 AND 255),
    CHECK (resolved_native_finish_reason IS NULL OR octet_length(resolved_native_finish_reason) BETWEEN 1 AND 255),
    CHECK (resolved_prompt_tokens IS NULL OR resolved_prompt_tokens >= 0),
    CHECK (resolved_completion_tokens IS NULL OR resolved_completion_tokens >= 0),
    CHECK (resolved_reasoning_tokens IS NULL OR resolved_reasoning_tokens >= 0),
    CHECK (resolved_cached_tokens IS NULL OR resolved_cached_tokens >= 0),
    CHECK (
        (resolved_cost IS NULL AND resolved_cost_currency IS NULL) OR
        (resolved_cost IS NOT NULL AND resolved_cost >= 0
         AND resolved_cost_currency IS NOT NULL
         AND resolved_cost_currency IN ('credits', 'rub'))
    ),
    CHECK (reported_attempt_count IS NULL OR reported_attempt_count >= 0),
    CHECK (attempt_epoch >= 0 AND epoch_try_count >= 0 AND total_try_count >= 0),
    CHECK (last_error_class IS NULL OR last_error_class IN
        ('not_found', 'not_ready', 'rate_limit', 'auth', 'timeout', 'connection', 'server', 'schema'))
);

CREATE INDEX call_route_enrichments_due
    ON call_route_enrichments (next_attempt_at, router)
    WHERE status IN ('pending', 'retry', 'in_progress');
CREATE INDEX call_route_enrichments_router_status
    ON call_route_enrichments (router, status, updated_at DESC);
CREATE INDEX call_route_enrichments_resolved_provider
    ON call_route_enrichments (router, resolved_upstream_provider)
    WHERE status = 'complete';

CREATE TABLE call_route_attempts (
    call_id       uuid        NOT NULL,
    call_ts       timestamptz NOT NULL,
    attempt_no    int         NOT NULL,
    provider_name text        NOT NULL,
    model         text,
    http_status   int,
    PRIMARY KEY (call_id, call_ts, attempt_no),
    FOREIGN KEY (call_id, call_ts)
        REFERENCES call_route_enrichments (call_id, call_ts) ON DELETE CASCADE,
    CHECK (attempt_no > 0),
    CHECK (octet_length(provider_name) BETWEEN 1 AND 255),
    CHECK (model IS NULL OR octet_length(model) BETWEEN 1 AND 255),
    CHECK (http_status IS NULL OR http_status BETWEEN 100 AND 599)
);
