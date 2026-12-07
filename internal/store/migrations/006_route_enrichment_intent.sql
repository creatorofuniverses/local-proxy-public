-- Capture the bounded OpenRouter generation id returned in a response header
-- and durable intent for the asynchronous route-enrichment worker. Historical
-- rows remain untouched; false means either ineligible or already materialized.
ALTER TABLE calls
    ADD COLUMN IF NOT EXISTS response_header_generation_id text,
    ADD COLUMN IF NOT EXISTS route_enrichment_pending boolean NOT NULL DEFAULT false;

ALTER TABLE calls
    ADD CONSTRAINT calls_response_header_generation_id_bounded
    CHECK (
        response_header_generation_id IS NULL
        OR octet_length(response_header_generation_id) BETWEEN 1 AND 255
    );
