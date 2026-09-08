-- =============================================================================
-- Quarkus Outbox Pattern — migrate headers from key=value; format to JSON
-- DB:      MySQL 8.0+ / MariaDB 10.6+
-- Tool:    Flyway
-- Version: V2
-- =============================================================================
--
-- MySQL doesn't have PL/pgSQL's expressiveness, so this uses a plain UPDATE
-- with JSON_OBJECT and regular expressions instead.
--
-- NOTE: MySQL can't convert an arbitrary key=value; format to JSON in plain
-- SQL as elegantly as PostgreSQL. The approach below uses a stored procedure,
-- which is dropped again after the migration runs.
--
-- Alternative: if you'd rather not do this in SQL, run this migration as a
-- one-off Java/Python script instead.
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
          AND headers NOT LIKE '{%';   -- skip rows already converted

    DECLARE CONTINUE HANDLER FOR NOT FOUND SET done = TRUE;

    OPEN cur;
    read_loop: LOOP
        FETCH cur INTO event_id, raw_hdrs;
        IF done THEN LEAVE read_loop; END IF;

        -- Simple conversion: expects the "k1=v1;k2=v2;" format
        -- MySQL 8.0+ supports JSON_OBJECT and dynamic expressions
        BEGIN
            DECLARE CONTINUE HANDLER FOR SQLEXCEPTION
            BEGIN
                SET skipped = skipped + 1;
            END;

            -- Build the JSON by concatenating pairs (MySQL has no split-in-a-loop)
            -- For each row, call the JSON_OBJECT helper with pairs extracted
            -- via REGEXP_SUBSTR
            --
            -- Limitation: this implementation handles up to 10 key=value pairs.
            -- Extend the SELECT below for more headers than that.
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
