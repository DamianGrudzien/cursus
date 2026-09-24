package io.github.damiangrudzien.outbox.core.serialization;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import lombok.extern.slf4j.Slf4j;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Serializes/deserializes {@code OutboxEvent.headers} to and from the {@code TEXT} column used
 * by the JDBC storage schema. Used by {@code JdbcOutboxRepository} on every {@code save} and on
 * every row read back from the database.
 *
 * <h2>Why JSON instead of key=value?</h2>
 * The legacy {@code key1=value1;key2=value2} format broke whenever a header value itself
 * contained a {@code =} or {@code ;} character (e.g. a value like {@code a=b;c}). JSON supports
 * arbitrary text values without that ambiguity.
 *
 * <h2>On-disk format</h2>
 * <pre>
 * {"Content-Type":"application/json","X-Correlation-Id":"abc-123"}
 * </pre>
 *
 * <h2>Backward compatibility</h2>
 * On read, a value is only attempted as JSON if its first character is an opening curly brace.
 * If it isn't — or if parsing as JSON fails — {@link #deserialize(String)} falls back to
 * parsing the legacy {@code key=value;} format and logs a warning, so rows written before the
 * migration to JSON remain readable without a data migration.
 *
 * <h2>Null safety</h2>
 * {@link #serialize(Map)} maps {@code null} and an empty map to {@code null} (no column value
 * persisted). {@link #deserialize(String)} maps {@code null} and a blank string to an empty,
 * unmodifiable map — never {@code null}.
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
     * Serializes a headers map to a JSON string suitable for the {@code TEXT} headers column.
     *
     * @param headers headers to serialize; {@code null} or empty yields {@code null}
     * @return JSON representation of {@code headers}, or {@code null} if {@code headers} is
     *         {@code null} or empty
     * @throws OutboxSerializationException if Jackson fails to serialize {@code headers} to JSON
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
     * Deserializes the raw value of the headers column back to a headers map. A value starting
     * with an opening curly brace is parsed as JSON; anything else — or a value that starts
     * with one but fails to parse as JSON — falls back to the legacy {@code key=value;} format
     * for backward compatibility with rows written before this serializer existed.
     *
     * @param raw raw value of the headers column; {@code null} or blank yields an empty map
     * @return an unmodifiable headers map; never {@code null}
     */
    public Map<String, String> deserialize(String raw) {
        if (raw == null || raw.isBlank()) {
            return Collections.emptyMap();
        }

        if (raw.startsWith("{")) {
            try {
                Map<String, String> parsed = objectMapper.readValue(raw, MAP_TYPE);
                return Collections.unmodifiableMap(parsed);
            } catch (JsonProcessingException e) {
                // Never logs the raw value: headers commonly carry values an application wants
                // treated as sensitive (e.g. an Authorization header), and a WARN-level log is
                // far more likely to be enabled in production than the storage layer's own access
                // controls on the headers column — logging it here would be a second, easily
                // overlooked place secrets leak from.
                log.warn("Failed to parse headers as JSON ({} chars), attempting legacy format.", raw.length());
            }
        }

        return parseLegacyFormat(raw);
    }

    // -------------------------------------------------------------------------
    // Internal
    // -------------------------------------------------------------------------

    /**
     * Parses the legacy {@code key1=value1;key2=value2} format used before headers were
     * serialized as JSON. Pairs without an {@code =} are skipped and logged at debug level
     * rather than failing the whole deserialization.
     */
    private Map<String, String> parseLegacyFormat(String raw) {
        // Not logging the raw value here either — same reasoning as deserialize()'s JSON-parse
        // failure log above.
        log.warn("Parsing outbox headers using legacy format (key=value;). " +
                 "Consider migrating existing rows to JSON format.");

        Map<String, String> map = new HashMap<>();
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
