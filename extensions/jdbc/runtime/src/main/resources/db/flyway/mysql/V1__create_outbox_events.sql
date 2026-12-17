-- Cursus outbox schema, version 1 - MySQL 8.0.13+ / MariaDB 10.6+.

CREATE TABLE IF NOT EXISTS outbox_events
(
    -- Unique event identifier
    id             VARCHAR(36)   NOT NULL,

    -- Logical event type
    event_type     VARCHAR(255)  NOT NULL,

    -- Type of the aggregate the event belongs to
    aggregate_type VARCHAR(255)  NOT NULL,

    -- Identifier of the aggregate; the unit of delivery order
    aggregate_id   VARCHAR(255)  NOT NULL,

    -- Serialized event payload (MEDIUMTEXT: up to 16 MB; TEXT ends at 64 KB)
    payload        MEDIUMTEXT    NOT NULL,

    -- Event headers as a JSON object; NULL when there are none
    headers        TEXT,

    -- Lifecycle status
    status         ENUM('PENDING','PROCESSING','PUBLISHED','FAILED','DEAD')
                   NOT NULL DEFAULT 'PENDING',

    -- Number of failed publish attempts
    retry_count    INT           NOT NULL DEFAULT 0,

    -- Error of the most recent failed attempt
    last_error     TEXT,

    -- Timestamps are DATETIME(3) in UTC, not TIMESTAMP: TIMESTAMP converts through the session
    -- time zone and ends in 2038.

    -- When the event was created
    created_at     DATETIME(3)   NOT NULL DEFAULT (UTC_TIMESTAMP(3)),

    -- When the event was published; NULL until then
    published_at   DATETIME(3),

    -- When the current claim (lease) expires; NULL when not claimed
    locked_until   DATETIME(3),

    -- Identifier of the instance holding the lease; NULL when not claimed
    locked_by      VARCHAR(255),

    -- Earliest time of the next attempt of a failed event
    next_retry_at  DATETIME(3),

    -- Insertion order, assigned by the database; the delivery order within an aggregate
    -- (AUTO_INCREMENT must be a key, hence the unique key below)
    seq            BIGINT        NOT NULL AUTO_INCREMENT,

    CONSTRAINT pk_outbox_events PRIMARY KEY (id),
    CONSTRAINT uk_outbox_events_seq UNIQUE (seq)

) ENGINE=InnoDB
  DEFAULT CHARSET=utf8mb4
  ROW_FORMAT=DYNAMIC;

-- No fixed collation: utf8mb4's default differs between MySQL and MariaDB versions, and comparing
-- columns of two collations fails, so a fixed one would clash with other tables of the database.

-- No partial indexes in MySQL: the indexes below lead with status instead.

-- Events of one status by age
CREATE INDEX idx_outbox_status_created
    ON outbox_events (status, created_at);

-- Events of one aggregate by status, in order
CREATE INDEX idx_outbox_aggregate_seq
    ON outbox_events (aggregate_id, status, seq);

-- Claimed events by lease expiry
CREATE INDEX idx_outbox_status_locked_until
    ON outbox_events (status, locked_until);

-- Failed events by next attempt
CREATE INDEX idx_outbox_status_next_retry_at
    ON outbox_events (status, next_retry_at);

-- Published events by publication time
CREATE INDEX idx_outbox_published_at
    ON outbox_events (status, published_at);
