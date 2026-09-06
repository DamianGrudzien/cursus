CREATE INDEX IF NOT EXISTS idx_outbox_aggregate_status
    ON outbox_events(aggregate_id, status);
