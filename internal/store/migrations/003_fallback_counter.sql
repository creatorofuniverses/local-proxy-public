-- fallback_events_total mirrors store.Async.FallbackWritten(): the number
-- of events that were appended to the JSONL fallback file rather than
-- written to Postgres (queue full or the sink itself failing). A
-- successful fallback append does NOT increment dropped_events_total —
-- the event was not lost from the process's point of view — but nothing
-- in this codebase ever reads that file back into the database (see
-- README's "Известные ограничения"), so a row counted here is, in
-- practice, just as absent from calls as a dropped one until someone
-- loads the file by hand. Without this column dropped_events_total alone
-- stays flat through an entire outage window and the loss is invisible.
ALTER TABLE proxy_health
    ADD COLUMN IF NOT EXISTS fallback_events_total bigint NOT NULL DEFAULT 0;
