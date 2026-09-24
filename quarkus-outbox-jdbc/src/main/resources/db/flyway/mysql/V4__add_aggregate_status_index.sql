-- No "IF NOT EXISTS": unlike MariaDB, MySQL 8.x does not support it on CREATE INDEX (only on
-- CREATE TABLE) — it's a MariaDB-only extension. Flyway already guarantees this migration runs
-- at most once, so it isn't needed here anyway.
CREATE INDEX idx_outbox_aggregate_status
    ON outbox_events(aggregate_id, status);
