-- Which pooled upstream key served the call (ADR-0004). An operator-chosen
-- label, never key material. Historical rows stay NULL, which means the
-- literal label 'default' that legacy single-key config normalizes to.
-- Safe to re-run: the runner commits a body and its schema_migrations row
-- separately, so a crash between them replays this file.
ALTER TABLE calls
    ADD COLUMN IF NOT EXISTS upstream_key_label text;

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'calls_upstream_key_label_format'
          AND conrelid = 'calls'::regclass
    ) THEN
        ALTER TABLE calls
            ADD CONSTRAINT calls_upstream_key_label_format
            CHECK (upstream_key_label IS NULL OR upstream_key_label ~ '^[a-z0-9_-]{1,32}$');
    END IF;
END $$;
