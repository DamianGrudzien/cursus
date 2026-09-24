-- Serves the earliest-per-aggregate correlated subquery in LOCK_PENDING_SQL / LOCK_FAILED_SQL
-- (WHERE aggregate_id = ? AND status = ? ORDER BY created_at, id LIMIT 1) straight off the index,
-- instead of fetching and sorting every PENDING/FAILED row of that aggregate for each candidate.
-- With only idx_outbox_aggregate_status (V4), that cost grows with a hot aggregate's backlog, and
-- OutboxProcessor's drain loop (outbox.polling.drain-max-duration) pays it on every back-to-back
-- claim. Its (aggregate_id, status) prefix also covers the NOT EXISTS subquery, which makes V4's
-- index redundant — kept for now, to be dropped by a later migration.
-- No "IF NOT EXISTS": MySQL 8.x doesn't support it on CREATE INDEX (see V4).
CREATE INDEX idx_outbox_aggregate_order
    ON outbox_events(aggregate_id, status, created_at, id);
