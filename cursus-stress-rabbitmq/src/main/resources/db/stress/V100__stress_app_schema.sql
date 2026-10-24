-- The shop's business tables. Versioned from V100 so they can share one Flyway history table with
-- the library's own migrations (classpath:db/flyway/postgresql, V1..V99) without clashing. The
-- verifier's tables live in its own database (cursus-stress-core, db/verifier).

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
