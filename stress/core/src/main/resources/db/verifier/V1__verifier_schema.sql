-- The verifier's own database, separate from the storage under test (PostgreSQL, MySQL, MongoDB,
-- ...): what reached the broker, as seen by an independent consumer, and the dead letters recorded by
-- the OutboxDeadEvent observer. event_id is COLLATE "C" so that ORDER BY event_id is binary order,
-- the order the report merges these rows with the storage's outbox events in.

-- One row per physical delivery the verifier has processed (a Kafka record; a RabbitMQ delivery,
-- keyed by queue, connection and delivery tag). Makes the verifier's own Kafka re-reads (crash
-- before offset commit) idempotent, so they are never mistaken for duplicates produced by the
-- outbox.
CREATE TABLE verifier_delivery
(
    topic         VARCHAR(255) NOT NULL,
    partition     INT          NOT NULL,
    record_offset BIGINT       NOT NULL,
    event_id      VARCHAR(36)  NOT NULL,
    PRIMARY KEY (topic, partition, record_offset)
);

-- One row per distinct outbox event id seen on the broker.
CREATE TABLE verifier_event
(
    event_id          VARCHAR(36) COLLATE "C" NOT NULL PRIMARY KEY,
    aggregate_type    VARCHAR(255) NOT NULL,
    aggregate_id      VARCHAR(255) NOT NULL,
    seq               BIGINT       NOT NULL,
    delivery_count    INT          NOT NULL,
    e2e_latency_ms    BIGINT       NOT NULL,
    first_received_at TIMESTAMPTZ  NOT NULL
);

-- Highest seq seen so far per aggregate.
CREATE TABLE verifier_aggregate_progress
(
    aggregate_type VARCHAR(255) NOT NULL,
    aggregate_id   VARCHAR(255) NOT NULL,
    last_seq       BIGINT       NOT NULL,
    PRIMARY KEY (aggregate_type, aggregate_id)
);

-- A first delivery of an event whose seq is not greater than one already seen for the same
-- aggregate: a per-aggregate ordering violation.
CREATE TABLE verifier_ordering_violation
(
    event_id       VARCHAR(36)  NOT NULL PRIMARY KEY,
    aggregate_type VARCHAR(255) NOT NULL,
    aggregate_id   VARCHAR(255) NOT NULL,
    seq            BIGINT       NOT NULL,
    previous_seq   BIGINT       NOT NULL,
    detected_at    TIMESTAMPTZ  NOT NULL
);

-- Dead-letter sink fed by the @ObservesAsync OutboxDeadEvent handler.
CREATE TABLE dead_letter
(
    event_id       VARCHAR(36)  NOT NULL PRIMARY KEY,
    event_type     VARCHAR(255) NOT NULL,
    aggregate_type VARCHAR(255) NOT NULL,
    aggregate_id   VARCHAR(255) NOT NULL,
    attempts       INT          NOT NULL,
    last_error     TEXT,
    recorded_at    TIMESTAMPTZ  NOT NULL,
    recorded_by    VARCHAR(255) NOT NULL
);
