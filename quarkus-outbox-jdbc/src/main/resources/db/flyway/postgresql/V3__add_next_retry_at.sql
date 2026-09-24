-- TIMESTAMPTZ, not bare TIMESTAMP: matches every other timestamp column in this schema (see V1).
-- A bare TIMESTAMP column here would store next_retry_at without any timezone normalization,
-- while every other timestamp column on this table is TIMESTAMPTZ — comparing the two under a
-- non-UTC session/JVM timezone could disagree by the session's UTC offset.
ALTER TABLE outbox_events
    ADD COLUMN next_retry_at TIMESTAMPTZ;