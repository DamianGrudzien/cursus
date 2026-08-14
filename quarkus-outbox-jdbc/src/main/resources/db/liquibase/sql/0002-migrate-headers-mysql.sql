-- =============================================================================
-- Quarkus Outbox Pattern — migracja headersów z formatu key=value; do JSON
-- DB:      MySQL 8.0+ / MariaDB 10.6+
-- Tool:    Flyway
-- Version: V2
-- =============================================================================
--
-- MySQL nie ma tak rozbudowanego PL/pgSQL jak PostgreSQL, dlatego używamy
-- prostego UPDATE z JSON_OBJECT i wyrażeniami regularnymi.
--
-- UWAGA: MySQL nie obsługuje konwersji dowolnego formatu key=value; → JSON
-- w czystym SQL tak elegancko jak PostgreSQL. Poniższe podejście używa
-- procedury składowanej, którą usuwamy po migracji.
--
-- Alternatywa: jeśli wolisz, możesz tę migrację wykonać jednorazowym
-- skryptem Java/Python zamiast SQL.
-- =============================================================================

DROP PROCEDURE IF EXISTS outbox_migrate_headers;

DELIMITER $$

CREATE PROCEDURE outbox_migrate_headers()
BEGIN
    DECLARE done       INT DEFAULT FALSE;
    DECLARE event_id   VARCHAR(36);
    DECLARE raw_hdrs   TEXT;
    DECLARE json_result TEXT;
    DECLARE converted  INT DEFAULT 0;
    DECLARE skipped    INT DEFAULT 0;

    DECLARE cur CURSOR FOR
        SELECT id, headers
        FROM outbox_events
        WHERE headers IS NOT NULL
          AND headers != ''
          AND headers NOT LIKE '{%';   -- pomiń już skonwertowane

    DECLARE CONTINUE HANDLER FOR NOT FOUND SET done = TRUE;

    OPEN cur;
    read_loop: LOOP
        FETCH cur INTO event_id, raw_hdrs;
        IF done THEN LEAVE read_loop; END IF;

        -- Prosta konwersja: oczekujemy formatu "k1=v1;k2=v2;"
        -- MySQL 8.0+ wspiera JSON_OBJECT i dynamiczne wyrażenia
        BEGIN
            DECLARE CONTINUE HANDLER FOR SQLEXCEPTION
            BEGIN
                SET skipped = skipped + 1;
            END;

            -- Budujemy JSON przez konkatenację par (MySQL nie ma split w loopie)
            -- Dla każdego wiersza wywołujemy pomocniczą funkcję JSON_OBJECT
            -- z parami wyekstrahowanymi przez REGEXP_SUBSTR
            --
            -- Ograniczenie: ta implementacja obsługuje do 10 par key=value.
            -- Dla większej liczby headersów rozszerz poniższy SELECT.
            SET json_result = (
                SELECT JSON_OBJECTAGG(
                    TRIM(SUBSTRING_INDEX(pair, '=', 1)),
                    TRIM(SUBSTRING(pair, LOCATE('=', pair) + 1))
                )
                FROM (
                    SELECT TRIM(value) AS pair
                    FROM JSON_TABLE(
                        CONCAT('["', REPLACE(REPLACE(raw_hdrs, ';', '","'), '""', ''), '"]'),
                        '$[*]' COLUMNS (value VARCHAR(500) PATH '$')
                    ) jt
                    WHERE TRIM(value) != ''
                      AND LOCATE('=', TRIM(value)) > 0
                ) pairs
            );

            IF json_result IS NOT NULL AND json_result != 'null' THEN
                UPDATE outbox_events
                SET headers = json_result
                WHERE id = event_id;
                SET converted = converted + 1;
            ELSE
                SET skipped = skipped + 1;
            END IF;
        END;
    END LOOP;

    CLOSE cur;
    SELECT CONCAT('Outbox headers migration complete: converted=', converted,
                  ', skipped=', skipped) AS migration_result;
END$$

DELIMITER ;

CALL outbox_migrate_headers();
DROP PROCEDURE IF EXISTS outbox_migrate_headers;
