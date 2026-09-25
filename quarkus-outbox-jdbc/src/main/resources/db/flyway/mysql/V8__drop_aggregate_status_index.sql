-- idx_outbox_aggregate_status (aggregate_id, status) from V4 is a strict prefix of V7's
-- idx_outbox_aggregate_seq (aggregate_id, status, seq), which serves every query V4's index did.
-- Keeping both only costs write amplification on every insert and status change.
DROP INDEX idx_outbox_aggregate_status ON outbox_events;
