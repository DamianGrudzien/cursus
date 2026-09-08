-- =============================================================================
-- Quarkus Outbox Pattern — migrate headers from key=value; format to JSON
-- DB:      PostgreSQL 12+
-- Tool:    Flyway
-- Version: V2
-- =============================================================================
--
-- This migration is only needed if you used an earlier version of the library
-- that stored headers in the "key1=value1;key2=value2" format.
--
-- New installs can skip this migration (it's safe — idempotent).
-- Rows whose headers are already JSON are left untouched.
--
-- Strategy: convert the key=value; format to JSON using PL/pgSQL.
-- Rows with NULL headers, or headers already in JSON form (starting with '{'),
-- are skipped.
-- =============================================================================

DO $$
DECLARE
    rec         RECORD;
    pairs       TEXT[];
    pair        TEXT;
    kv          TEXT[];
    json_obj    TEXT;
    converted   INT := 0;
    skipped     INT := 0;
BEGIN
    FOR rec IN
        SELECT id, headers
        FROM outbox_events
        WHERE headers IS NOT NULL
          AND headers != ''
          AND headers NOT LIKE '{%'   -- Skip rows already converted (JSON)
    LOOP
        BEGIN
            -- Split on ';', build the JSON manually
            json_obj := '{';
            pairs := string_to_array(rec.headers, ';');
            FOR pair IN SELECT unnest(pairs) LOOP
                pair := trim(pair);
                CONTINUE WHEN pair = '';
                kv := string_to_array(pair, '=');
                CONTINUE WHEN array_length(kv, 1) < 2;

                -- The key is kv[1], the value is everything else (in case '=' appears in the value)
                json_obj := json_obj
                    || '"' || replace(kv[1], '"', '\"') || '"'
                    || ':'
                    || '"' || replace(
                                  array_to_string(kv[2:array_length(kv,1)], '='),
                                  '"', '\"'
                               ) || '"'
                    || ',';
            END LOOP;

            -- Strip the trailing comma, close the object
            IF json_obj = '{' THEN
                -- No pairs to convert — use an empty JSON object
                json_obj := '{}';
            ELSE
                json_obj := left(json_obj, length(json_obj) - 1) || '}';
            END IF;

            -- Validate the JSON is well-formed before writing it
            PERFORM json_obj::json;

            UPDATE outbox_events
            SET headers = json_obj
            WHERE id = rec.id;

            converted := converted + 1;

        EXCEPTION WHEN OTHERS THEN
            -- Don't abort the whole migration over one bad row
            RAISE WARNING 'Could not convert headers for outbox event id=%, headers=[%]. Error: %',
                rec.id, rec.headers, SQLERRM;
            skipped := skipped + 1;
        END;
    END LOOP;

    RAISE NOTICE 'Outbox headers migration complete: converted=%, skipped=%', converted, skipped;
END;
$$;
