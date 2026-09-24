-- Supports LOCK_FAILED_SQL's WHERE status = 'FAILED' AND next_retry_at <= ? (and its
-- earliest-per-aggregate correlated subquery). Partial, like idx_outbox_processing_locked_until
-- and idx_outbox_published_at in V1: next_retry_at is only meaningful for FAILED rows, so a full
-- index would waste space indexing every PENDING/PROCESSING/PUBLISHED/DEAD row's (usually NULL)
-- value for no benefit. Without this, that query is a sequential scan whenever FAILED rows exist.
CREATE INDEX IF NOT EXISTS idx_outbox_failed_next_retry_at
    ON outbox_events (next_retry_at)
    WHERE status = 'FAILED';
