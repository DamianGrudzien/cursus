package io.github.damiangrudzien.cursus.core.internal;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.ObjectMapper;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.util.Collections;
import java.util.Map;

/**
 * Serializes/deserializes {@code OutboxEvent.headers} to and from the {@code TEXT} column used
 * by the JDBC storage schema. Used by {@code JdbcOutboxRepository} on every {@code save} and on
 * every row read back from the database.
 *
 * <h2>On-disk format</h2>
 * A JSON object, which carries arbitrary text values (including {@code =}, {@code ;} or quotes):
 * <pre>
 * {"Content-Type":"application/json","X-Correlation-Id":"abc-123"}
 * </pre>
 *
 * <h2>Unreadable values</h2>
 * A value that isn't a valid JSON object (only possible if the column was edited by hand) is read
 * as the single header {@link #UNREADABLE_HEADERS}, with a warning, never as an exception:
 * headers are read while claiming, and a throwing read would make one bad row fail every claim of
 * the batch it lands in. {@code OutboxProcessor} fails such an event instead of publishing it -
 * published with its headers missing, it could go to another topic (no {@code _outbox_topic})
 * and reach consumers without the headers they rely on. Fixing the column lets the next retry
 * publish it.
 *
 * <h2>Null safety</h2>
 * {@link #serialize(Map)} maps {@code null} and an empty map to {@code null} (no column value
 * persisted). {@link #deserialize(String)} maps {@code null} and a blank string to an empty,
 * unmodifiable map — never {@code null}.
 */
@ApplicationScoped
public class OutboxHeadersSerializer {

    /** The only header of an event whose stored headers could not be read (see the class Javadoc). */
    public static final String UNREADABLE_HEADERS = "_outbox_headers_unreadable";

    private static final Logger log = Logger.getLogger(OutboxHeadersSerializer.class);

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
     * Deserializes the raw value of the headers column (a JSON object) back to a headers map.
     *
     * @param raw raw value of the headers column; {@code null} or blank yields an empty map
     * @return an unmodifiable headers map; never {@code null} — just {@link #UNREADABLE_HEADERS},
     *         with a warning, if {@code raw} isn't a valid JSON object (see the class Javadoc)
     */
    public Map<String, String> deserialize(String raw) {
        if (raw == null || raw.isBlank()) {
            return Collections.emptyMap();
        }

        try {
            Map<String, String> parsed = objectMapper.readValue(raw, MAP_TYPE);
            return parsed == null ? Collections.emptyMap() : Collections.unmodifiableMap(parsed);
        } catch (JsonProcessingException e) {
            // Never logs the raw value: headers commonly carry values an application wants
            // treated as sensitive (e.g. an Authorization header), and a WARN-level log is far
            // more likely to be enabled in production than the storage layer's own access
            // controls on the headers column — logging it here would be a second, easily
            // overlooked place secrets leak from.
            log.warnf("Outbox headers are not a valid JSON object (%s chars); the event will fail "
                    + "instead of being published without them.", raw.length());
            return Map.of(UNREADABLE_HEADERS, "true");
        }
    }
}
