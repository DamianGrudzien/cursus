-- Database-assigned ordering key per aggregate. Claim queries used to order an
-- aggregate's events by created_at, which comes from the application's clock: clock skew between
-- instances (or a caller-supplied createdAt) could publish an aggregate's events out of order.
-- seq is assigned at insert time, so within one aggregate it follows insertion order — equal to
-- commit order as long as the application serializes writes per aggregate. created_at stays as
-- metadata (and still orders aggregates against each other for batch fairness).
--
-- Existing rows are numbered in their old (created_at, id) order, so a PENDING backlog present
-- during the upgrade keeps the order it would have been published in before. AUTO_INCREMENT must
-- be a key, hence the UNIQUE key in the same ALTER; its counter continues from MAX(seq) + 1.
ALTER TABLE outbox_events ADD COLUMN seq BIGINT NULL;

UPDATE outbox_events o
JOIN (SELECT id, ROW_NUMBER() OVER (ORDER BY created_at, id) AS rn FROM outbox_events) r ON o.id = r.id
SET o.seq = r.rn;

ALTER TABLE outbox_events
    MODIFY seq BIGINT NOT NULL AUTO_INCREMENT,
    ADD UNIQUE KEY uk_outbox_events_seq (seq);

-- Serves every per-aggregate claim predicate (earlier-PENDING check, earliest FAILED, chain tail).
-- Replaces V6's (aggregate_id, status, created_at, id) index, which no query uses anymore.
-- No "IF NOT EXISTS" on CREATE INDEX in MySQL 8.x (see V4).
CREATE INDEX idx_outbox_aggregate_seq
    ON outbox_events(aggregate_id, status, seq);
DROP INDEX idx_outbox_aggregate_order ON outbox_events;
