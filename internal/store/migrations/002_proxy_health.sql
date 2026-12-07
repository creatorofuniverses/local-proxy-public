-- proxy_health carries periodic snapshots of in-process counters that
-- would otherwise only ever exist in memory and in logs. dropped_events_total
-- mirrors store.Async.Dropped(): the async event writer's at-most-once
-- delivery contract can lose events (queue full AND the JSONL fallback
-- write also failing), and that loss is invisible to any query against
-- calls, by definition — a dropped event never reaches calls at all. A
-- background writer (store.StartHealthRecorder) inserts one row here per
-- process roughly once a minute so the reliability dashboard can plot it
-- alongside failures_per_1000, instead of that number looking more
-- trustworthy than it is.
CREATE TABLE IF NOT EXISTS proxy_health (
    ts                   timestamptz PRIMARY KEY,
    dropped_events_total bigint NOT NULL
);
