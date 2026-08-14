-- =============================================================================
-- Quarkus Outbox Pattern — initial schema
-- DB:      MySQL 8.0+ / MariaDB 10.6+
-- Tool:    Flyway
-- Version: V1
-- =============================================================================
--
-- Aby użyć tej migracji, dodaj do application.properties:
--
--   quarkus.flyway.migrate-at-start=true
--   quarkus.flyway.locations=classpath:db/flyway/mysql
--   outbox.jdbc.auto-create-table=false
--
-- UWAGA: SELECT ... FOR UPDATE SKIP LOCKED wymaga MySQL 8.0+ lub MariaDB 10.6+.
--        Na starszych wersjach multi-instance safety nie jest gwarantowana.
--
-- =============================================================================

CREATE TABLE IF NOT EXISTS outbox_events
(
    -- Unikalny identyfikator eventu (UUID generowany przez aplikację)
    id             VARCHAR(36)   NOT NULL,

    -- Logiczny typ eventu (np. "OrderCreated", "PaymentProcessed")
    event_type     VARCHAR(255)  NOT NULL,

    -- Typ agregatu domenowego (np. "Order", "Payment")
    aggregate_type VARCHAR(255)  NOT NULL,

    -- Identyfikator agregatu — klucz wiadomości Kafka
    aggregate_id   VARCHAR(255)  NOT NULL,

    -- Serializowany payload eventu (JSON)
    -- MEDIUMTEXT dla payloadów do 16MB; zmień na TEXT (64KB) jeśli wystarczy
    payload        MEDIUMTEXT    NOT NULL,

    -- Nagłówki jako JSON (np. {"X-Correlation-Id":"abc"})
    headers        TEXT,

    -- Cykl życia: PENDING → PROCESSING → PUBLISHED | FAILED → DEAD
    -- ENUM zamiast VARCHAR — mniejszy rozmiar wiersza + implicit CHECK
    status         ENUM('PENDING','PROCESSING','PUBLISHED','FAILED','DEAD')
                   NOT NULL DEFAULT 'PENDING',

    -- Liczba nieudanych prób publikacji
    retry_count    INT           NOT NULL DEFAULT 0,

    -- Komunikat błędu z ostatniej nieudanej próby
    last_error     TEXT,

    -- Timestamp utworzenia eventu
    -- DATETIME(3) — precyzja do milisekund (MySQL DATETIME bez (3) traci subsekund)
    created_at     DATETIME(3)   NOT NULL DEFAULT NOW(3),

    -- Timestamp pomyślnej publikacji
    published_at   DATETIME(3),

    -- Multi-instance: timestamp wygaśnięcia lease
    locked_until   DATETIME(3),

    -- Multi-instance: UUID instancji JVM która przejęła event
    locked_by      VARCHAR(255),

    CONSTRAINT pk_outbox_events PRIMARY KEY (id)

) ENGINE=InnoDB
  DEFAULT CHARSET=utf8mb4
  COLLATE=utf8mb4_unicode_ci
  ROW_FORMAT=DYNAMIC;

-- =============================================================================
-- Indeksy
-- =============================================================================

-- Główny indeks pollingu (status, created_at)
-- MySQL nie obsługuje partial indexes — pełny indeks na obu kolumnach
CREATE INDEX idx_outbox_status_created
    ON outbox_events (status, created_at);

-- Indeks dla crash recovery — wiersze PROCESSING z wygasłym lease
-- MySQL nie ma partial indexes, indeks na (status, locked_until) spełnia tę samą rolę
CREATE INDEX idx_outbox_status_locked_until
    ON outbox_events (status, locked_until);

-- Indeks dla cleanup jobu
CREATE INDEX idx_outbox_published_at
    ON outbox_events (status, published_at);
