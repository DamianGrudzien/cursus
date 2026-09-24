-- Supports LOCK_FAILED_SQL's WHERE status = 'FAILED' AND next_retry_at <= ? (and its
-- earliest-per-aggregate correlated subquery). MySQL has no partial indexes (unlike the
-- PostgreSQL migration's equivalent), so this is a full index on (status, next_retry_at)
-- instead — same pattern as idx_outbox_status_locked_until/idx_outbox_status_published_at in V1.
-- No "IF NOT EXISTS": see V4 for why (MySQL 8.x rejects it on CREATE INDEX).
CREATE INDEX idx_outbox_status_next_retry_at
    ON outbox_events(status, next_retry_at);
