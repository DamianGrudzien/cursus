-- =============================================================================
-- Quarkus Outbox Pattern — initial schema
-- DB:      PostgreSQL 12+
-- Tool:    Flyway
-- Version: V1
-- =============================================================================
--
-- Aby użyć tej migracji, dodaj do application.properties:
--
--   quarkus.flyway.migrate-at-start=true
--   quarkus.flyway.locations=classpath:db/flyway/postgresql
--   outbox.jdbc.auto-create-table=false
--
-- =============================================================================

CREATE TABLE IF NOT EXISTS outbox_events
(
    -- Unikalny identyfikator eventu (UUID generowany przez aplikację)
    id             VARCHAR(36)  NOT NULL,

    -- Logiczny typ eventu (np. "OrderCreated", "PaymentProcessed")
    -- Używany domyślnie jako nazwa topicu Kafki
    event_type     VARCHAR(255) NOT NULL,

    -- Typ agregatu domenowego (np. "Order", "Payment")
    aggregate_type VARCHAR(255) NOT NULL,

    -- Identyfikator agregatu — używany jako klucz wiadomości Kafka
    -- (zapewnia kolejność eventów w ramach jednego agregatu)
    aggregate_id   VARCHAR(255) NOT NULL,

    -- Serializowany payload eventu (JSON)
    payload        TEXT         NOT NULL,

    -- Opcjonalne nagłówki jako JSON (np. {"X-Correlation-Id":"abc"})
    -- Poprzedni format key=value; jest nadal obsługiwany (backwards compat)
    headers        TEXT,

    -- Cykl życia eventu: PENDING → PROCESSING → PUBLISHED | FAILED → DEAD
    status         VARCHAR(20)  NOT NULL DEFAULT 'PENDING',

    -- Liczba nieudanych prób publikacji
    retry_count    INT          NOT NULL DEFAULT 0,

    -- Komunikat błędu z ostatniej nieudanej próby
    last_error     TEXT,

    -- Timestamp utworzenia eventu (tz-aware)
    created_at     TIMESTAMPTZ  NOT NULL DEFAULT NOW(),

    -- Timestamp pomyślnej publikacji (NULL dopóki nie opublikowany)
    published_at   TIMESTAMPTZ,

    -- Multi-instance safety: timestamp wygaśnięcia blokady (lease)
    -- NULL gdy event nie jest aktualnie przetwarzany
    locked_until   TIMESTAMPTZ,

    -- Multi-instance safety: UUID instancji JVM która przejęła event
    -- Przydatne do diagnostyki przy wielu podach
    locked_by      VARCHAR(255),

    CONSTRAINT pk_outbox_events PRIMARY KEY (id),
    CONSTRAINT chk_outbox_status CHECK (
        status IN ('PENDING', 'PROCESSING', 'PUBLISHED', 'FAILED', 'DEAD')
    )
);

-- =============================================================================
-- Indeksy
-- =============================================================================

-- Główny indeks pollingu — pokrywa zapytania:
--   SELECT ... WHERE status = 'PENDING'   ORDER BY created_at
--   SELECT ... WHERE status = 'FAILED'    ORDER BY created_at
--   SELECT ... WHERE status = 'PROCESSING' AND locked_until < NOW()
CREATE INDEX IF NOT EXISTS idx_outbox_status_created
    ON outbox_events (status, created_at);

-- Indeks dla crash recovery — resetowanie przeterminowanych blokad
-- Partial index: tylko wiersze PROCESSING mają sensowne locked_until
CREATE INDEX IF NOT EXISTS idx_outbox_processing_locked_until
    ON outbox_events (locked_until)
    WHERE status = 'PROCESSING';

-- Indeks dla cleanup jobu — usuwanie starych PUBLISHED eventów
CREATE INDEX IF NOT EXISTS idx_outbox_published_at
    ON outbox_events (published_at)
    WHERE status = 'PUBLISHED';

-- =============================================================================
-- Komentarze do kolumn (widoczne w psql \d+ outbox_events)
-- =============================================================================

COMMENT ON TABLE outbox_events IS
    'Transactional Outbox Pattern — eventy oczekujące na publikację do brokera';

COMMENT ON COLUMN outbox_events.id IS
    'UUID eventu generowany przez aplikację';
COMMENT ON COLUMN outbox_events.event_type IS
    'Typ domenowy eventu; domyślnie używany jako nazwa topicu Kafka';
COMMENT ON COLUMN outbox_events.aggregate_type IS
    'Typ agregatu domenowego; używany w routingu topicu gdy useAggregateTypeAsTopicPrefix=true';
COMMENT ON COLUMN outbox_events.aggregate_id IS
    'ID agregatu; używany jako klucz wiadomości Kafka dla zachowania kolejności';
COMMENT ON COLUMN outbox_events.headers IS
    'Nagłówki przekazywane do brokera jako JSON: {"X-Correlation-Id":"abc"}';
COMMENT ON COLUMN outbox_events.status IS
    'Cykl życia: PENDING → PROCESSING → PUBLISHED | FAILED → DEAD';
COMMENT ON COLUMN outbox_events.locked_until IS
    'Czas wygaśnięcia lease przy przetwarzaniu wieloinstancyjnym';
COMMENT ON COLUMN outbox_events.locked_by IS
    'UUID instancji JVM która przejęła event (do diagnostyki)';
