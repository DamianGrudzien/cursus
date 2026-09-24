-- DATETIME(3), not TIMESTAMP: matches every other timestamp column in this schema (see V1).
-- MySQL's TIMESTAMP type isn't just a naming difference from DATETIME — it silently converts
-- values to/from the session's time_zone on every read/write, while DATETIME stores the literal
-- value with no conversion. Mixing the two on the same table means next_retry_at would behave
-- differently from created_at/published_at/locked_until under a non-UTC session time_zone.
ALTER TABLE outbox_events
    ADD COLUMN next_retry_at DATETIME(3);