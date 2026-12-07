-- Privacy-safe, typed facts used to compare what a caller requested with
-- what the upstream response literally reported. All columns are nullable:
-- NULL preserves pre-feature history and distinguishes unknown/incomplete
-- telemetry from a field that was explicitly absent or false.
ALTER TABLE calls
    ADD COLUMN IF NOT EXISTS request_metadata_version             smallint,
    ADD COLUMN IF NOT EXISTS request_metadata_complete            boolean,
    ADD COLUMN IF NOT EXISTS requested_model_base                 text,
    ADD COLUMN IF NOT EXISTS requested_reasoning_effort           text,
    ADD COLUMN IF NOT EXISTS requested_max_tokens                 bigint,
    ADD COLUMN IF NOT EXISTS requested_provider_only              text[],
    ADD COLUMN IF NOT EXISTS requested_provider_allow_fallbacks   boolean,
    ADD COLUMN IF NOT EXISTS requested_model_provider             text,
    ADD COLUMN IF NOT EXISTS requested_model_allow_fallbacks      boolean,
    ADD COLUMN IF NOT EXISTS response_model                       text;
