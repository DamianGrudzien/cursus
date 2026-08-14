package io.github.quarkusoutbox.core.serialization;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.Map;

/**
 * Centralny komponent do serializacji i deserializacji nagłówków {@code OutboxEvent}
 * jako JSON — używany przez wszystkie implementacje {@code OutboxRepository}.
 *
 * <h2>Dlaczego JSON zamiast key=value?</h2>
 * Poprzedni format {@code key1=value1;key2=value2} pękał gdy wartość zawierała
 * znaki {@code =} lub {@code ;} (np. {@code Authorization: Bearer abc=xyz}).
 * JSON obsługuje dowolne wartości tekstowe bez dwuznaczności.
 *
 * <h2>Format w bazie</h2>
 * <pre>
 * {"Content-Type":"application/json","X-Correlation-Id":"abc-123"}
 * </pre>
 *
 * <h2>Kompatybilność wsteczna</h2>
 * Przy odczycie, jeśli wartość nie jest poprawnym JSON-em, serializer próbuje
 * sparsować ją jako stary format {@code key=value;} i loguje ostrzeżenie.
 * Dzięki temu migracja istniejących danych jest bezbolesna.
 *
 * <h2>Null safety</h2>
 * {@code null} i pusta mapa serializują się do {@code null} (brak kolumny w DB).
 * {@code null} i pusty string deserializują się do pustej niemodyfikowalnej mapy.
 */
@Slf4j
@ApplicationScoped
public class OutboxHeadersSerializer {

    private static final TypeReference<Map<String, String>> MAP_TYPE =
            new TypeReference<>() {};

    private final ObjectMapper objectMapper;

    @Inject
    public OutboxHeadersSerializer(ObjectMapper objectMapper) {
        this.objectMapper = objectMapper;
    }

    /**
     * Serializuje mapę nagłówków do JSON.
     *
     * @param headers mapa nagłówków; {@code null} lub pusta → zwraca {@code null}
     * @return JSON string lub {@code null}
     */
    public String serialize(Map<String, String> headers) {
        if (headers == null || headers.isEmpty()) {
            return null;
        }
        try {
            return objectMapper.writeValueAsString(headers);
        } catch (JsonProcessingException e) {
            throw new OutboxSerializationException(
                    "Failed to serialize outbox event headers to JSON", e);
        }
    }

    /**
     * Deserializuje JSON do mapy nagłówków.
     * Obsługuje również stary format {@code key=value;} dla kompatybilności wstecznej.
     *
     * @param raw wartość z kolumny headers w bazie; {@code null} lub pusty → pusta mapa
     * @return niemodyfikowalna mapa nagłówków; nigdy {@code null}
     */
    public Map<String, String> deserialize(String raw) {
        if (raw == null || raw.isBlank()) {
            return Collections.emptyMap();
        }

        // Próbujemy JSON (nowy format)
        if (raw.startsWith("{")) {
            try {
                Map<String, String> parsed = objectMapper.readValue(raw, MAP_TYPE);
                return Collections.unmodifiableMap(parsed);
            } catch (JsonProcessingException e) {
                log.warn("Failed to parse headers as JSON, attempting legacy format. Raw value: [{}]", raw);
            }
        }

        // Fallback: stary format key=value;key2=value2 (kompatybilność wsteczna)
        return parseLegacyFormat(raw);
    }

    // -------------------------------------------------------------------------
    // Internal
    // -------------------------------------------------------------------------

    /**
     * Parser starego formatu {@code key1=value1;key2=value2}.
     * Używany tylko dla wierszy zapisanych przed migracją do JSON.
     */
    private Map<String, String> parseLegacyFormat(String raw) {
        log.warn("Parsing outbox headers using legacy format (key=value;). " +
                 "Consider migrating existing rows to JSON format. Raw value: [{}]", raw);

        java.util.Map<String, String> map = new java.util.HashMap<>();
        for (String pair : raw.split(";")) {
            if (pair.isBlank()) continue;
            int eq = pair.indexOf('=');
            if (eq > 0) {
                map.put(pair.substring(0, eq).trim(), pair.substring(eq + 1));
            } else {
                log.debug("Skipping malformed header pair: [{}]", pair);
            }
        }
        return Collections.unmodifiableMap(map);
    }
}
