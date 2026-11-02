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
 * Converts {@code OutboxEvent.headers} to and from the JSON object stored in the JDBC schema's
 * {@code headers} column.
 * <p>
 * A stored value that isn't a JSON object, which takes editing the column by hand, reads as the
 * single header {@link #UNREADABLE_HEADERS} instead of throwing: headers are read while claiming,
 * and one bad row would fail every claim of its batch. {@code OutboxProcessor} then fails the event
 * rather than publish it without its headers, as it could reach the wrong topic.
 */
@ApplicationScoped
public class OutboxHeadersSerializer {

    /** The only header of an event whose stored headers could not be read. */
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
     * @param headers headers to serialize
     * @return their JSON form; {@code null} for {@code null} or no headers
     * @throws OutboxSerializationException if serialization fails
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
     * @param raw raw value of the column
     * @return an unmodifiable map, empty for {@code null} or a blank value, and holding just
     *         {@link #UNREADABLE_HEADERS} if {@code raw} isn't a JSON object
     */
    public Map<String, String> deserialize(String raw) {
        if (raw == null || raw.isBlank()) {
            return Collections.emptyMap();
        }

        try {
            Map<String, String> parsed = objectMapper.readValue(raw, MAP_TYPE);
            return parsed == null ? Collections.emptyMap() : Collections.unmodifiableMap(parsed);
        } catch (JsonProcessingException e) {
            // Without the raw value: headers can hold secrets, and this WARN reaches the logs.
            log.warnf("Outbox headers are not a valid JSON object (%s chars); the event will fail "
                    + "instead of being published without them.", raw.length());
            return Map.of(UNREADABLE_HEADERS, "true");
        }
    }
}
