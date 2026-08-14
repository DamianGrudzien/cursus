-- =============================================================================
-- Quarkus Outbox Pattern — migracja headersów z formatu key=value; do JSON
-- DB:      PostgreSQL 12+
-- Tool:    Flyway
-- Version: V2
-- =============================================================================
--
-- Migracja jest potrzebna TYLKO jeśli używałeś wcześniejszej wersji biblioteki
-- która zapisywała nagłówki w formacie "key1=value1;key2=value2".
--
-- Nowe instalacje mogą pominąć tę migrację (jest bezpieczna — idempotentna).
-- Wiersze z nagłówkami już w formacie JSON nie zostaną zmodyfikowane.
--
-- Strategia: konwertujemy format key=value; → JSON za pomocą PL/pgSQL.
-- Wiersze z NULL lub już w formacie JSON (zaczynające się od '{') są pomijane.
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
          AND headers NOT LIKE '{%'   -- Pomiń już skonwertowane (JSON)
    LOOP
        BEGIN
            -- Podziel po ';', zbuduj JSON ręcznie
            json_obj := '{';
            pairs := string_to_array(rec.headers, ';');
            FOR pair IN SELECT unnest(pairs) LOOP
                pair := trim(pair);
                CONTINUE WHEN pair = '';
                kv := string_to_array(pair, '=');
                CONTINUE WHEN array_length(kv, 1) < 2;

                -- Klucz to kv[1], wartość to reszta (na wypadek '=' w wartości)
                json_obj := json_obj
                    || '"' || replace(kv[1], '"', '\"') || '"'
                    || ':'
                    || '"' || replace(
                                  array_to_string(kv[2:array_length(kv,1)], '='),
                                  '"', '\"'
                               ) || '"'
                    || ',';
            END LOOP;

            -- Usuń trailing przecinek, zamknij obiekt
            IF json_obj = '{' THEN
                -- Brak par do skonwertowania — ustaw pusty JSON
                json_obj := '{}';
            ELSE
                json_obj := left(json_obj, length(json_obj) - 1) || '}';
            END IF;

            -- Walidacja poprawności JSON przed zapisem
            PERFORM json_obj::json;

            UPDATE outbox_events
            SET headers = json_obj
            WHERE id = rec.id;

            converted := converted + 1;

        EXCEPTION WHEN OTHERS THEN
            -- Nie przerywaj całej migracji przez jeden zepsuty wiersz
            RAISE WARNING 'Could not convert headers for outbox event id=%, headers=[%]. Error: %',
                rec.id, rec.headers, SQLERRM;
            skipped := skipped + 1;
        END;
    END LOOP;

    RAISE NOTICE 'Outbox headers migration complete: converted=%, skipped=%', converted, skipped;
END;
$$;
