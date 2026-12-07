-- Keep the cost/currency relationship two-valued. SQL CHECK constraints accept
-- UNKNOWN, so an explicit equality between the two IS NULL predicates closes
-- the NULL-currency gap even on databases that briefly applied migration 007
-- during development.
-- A mismatched legacy value has no trustworthy unit, so discard the pair
-- instead of guessing a currency and silently corrupting cost aggregates.
UPDATE call_route_enrichments
SET resolved_cost = NULL,
    resolved_cost_currency = NULL
WHERE (resolved_cost IS NULL) <> (resolved_cost_currency IS NULL);

ALTER TABLE call_route_enrichments
    ADD CONSTRAINT call_route_enrichments_cost_currency_pair
    CHECK (
        (resolved_cost IS NULL) = (resolved_cost_currency IS NULL)
        AND (
            resolved_cost IS NULL
            OR (resolved_cost >= 0 AND resolved_cost_currency IN ('credits', 'rub'))
        )
    );
