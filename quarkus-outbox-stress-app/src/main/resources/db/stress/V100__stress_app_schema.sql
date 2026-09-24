-- Schema of the stress-test application itself. Versioned from V100 so it can share one
-- Flyway history table with the library's own migrations (classpath:db/flyway/postgresql,
-- V1..V99) without clashing.

-- ---------------------------------------------------------------------------
-- Business tables (written in the same JTA transaction as the outbox row)
-- ---------------------------------------------------------------------------

CREATE TABLE shop_order
(
    id           VARCHAR(36)  NOT NULL PRIMARY KEY,
    customer_id  VARCHAR(64)  NOT NULL,
    amount_cents BIGINT       NOT NULL,
    status       VARCHAR(20)  NOT NULL,
    -- Incremented by every business mutation, each of which writes exactly one outbox row:
    -- SUM(event_seq) must always equal the number of Order outbox rows (atomicity check).
    event_seq    BIGINT       NOT NULL,
    created_at   TIMESTAMPTZ  NOT NULL,
    updated_at   TIMESTAMPTZ  NOT NULL
);

CREATE TABLE inventory_item
(
    sku       VARCHAR(64) NOT NULL PRIMARY KEY,
    quantity  BIGINT      NOT NULL,
    event_seq BIGINT      NOT NULL
);

-- ---------------------------------------------------------------------------
-- Verifier tables (written by the independent Kafka consumer)
-- ---------------------------------------------------------------------------

-- One row per physical Kafka record the verifier has processed. Makes the verifier's own
-- redeliveries (crash before offset commit) idempotent, so they are never mistaken for
-- duplicates produced by the outbox.
CREATE TABLE verifier_delivery
(
    topic      VARCHAR(255) NOT NULL,
    partition  INT          NOT NULL,
    record_offset BIGINT    NOT NULL,
    event_id   VARCHAR(36)  NOT NULL,
    PRIMARY KEY (topic, partition, record_offset)
);

-- One row per distinct outbox event id seen on Kafka.
CREATE TABLE verifier_event
(
    event_id         VARCHAR(36)  NOT NULL PRIMARY KEY,
    aggregate_type   VARCHAR(255) NOT NULL,
    aggregate_id     VARCHAR(255) NOT NULL,
    seq              BIGINT       NOT NULL,
    delivery_count   INT          NOT NULL,
    e2e_latency_ms   BIGINT       NOT NULL,
    first_received_at TIMESTAMPTZ NOT NULL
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

-- ---------------------------------------------------------------------------
-- Dead-letter sink fed by the @ObservesAsync OutboxDeadEvent handler
-- ---------------------------------------------------------------------------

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
