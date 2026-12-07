-- calls.unparsed and calls.peek_truncated both mean the same thing at
-- different points on the request/response path: this row's outcome and/or
-- metrics cannot be fully trusted, so it must not silently count toward the
-- purchasing headline (failures per 1000, docs/queries.sql Q1) as if it
-- were an ordinary, fully-observed call.
--
-- unparsed: the response body's telemetry was never actually parsed —
-- either the surface isn't modelled ('other': Responses API, embeddings —
-- see migrations/001_init.sql's surface column) or the response carried a
-- Content-Encoding this proxy does not decompress (see
-- internal/proxy/handler.go's modifyResponse: decompressing would risk
-- breaking byte-exact relaying, so a no-op parser is used instead, and it
-- always reports the stream "cleanly terminated" so a healthy compressed
-- stream is never misrecorded as stream_broken — but that same no-op
-- means a genuinely broken compressed stream now reads as 'ok' unless this
-- column says otherwise). Without this flag those rows would look like
-- flawless traffic they may not actually be.
--
-- peek_truncated: internal/proxy/handler.go's readAndPeekBody could not
-- establish both model and stream with certainty — the request body's
-- top-level JSON object did not close (or those two fields had not both
-- been found) within the bounded peek window, most commonly because a
-- large "messages" array pushed "model"/"stream" past it. A wrongly-false
-- stream picks the wrong response tap, so the row's outcome/metrics may be
-- wrong too.
ALTER TABLE calls
    ADD COLUMN IF NOT EXISTS unparsed       boolean NOT NULL DEFAULT false,
    ADD COLUMN IF NOT EXISTS peek_truncated boolean NOT NULL DEFAULT false;
