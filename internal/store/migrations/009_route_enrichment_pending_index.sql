-- Measured on six monthly partitions / 1,000,000 calls. Without this index,
-- LIMIT 100 scans every retained partition even with zero pending rows. Keep
-- provider first because materialization only considers configured adapters;
-- ts/id provide deterministic bounded ordering within that filtered set.
CREATE INDEX calls_route_enrichment_pending
    ON calls (provider, ts, id)
    WHERE route_enrichment_pending;
