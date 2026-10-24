package io.github.damiangrudzien.cursus.core.internal;

import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.*;

/**
 * Unit tests for {@link OutboxHeadersSerializer}.
 *
 * Covers:
 * - Happy path: serialize → deserialize round trip
 * - Edge cases: null, empty, single entry
 * - Values with special characters (= ; { } " spaces)
 * - Legacy format backwards compatibility
 * - Immutability of returned map
 */
class OutboxHeadersSerializerTest {

    private OutboxHeadersSerializer serializer;

    @BeforeEach
    void setUp() {
        serializer = new OutboxHeadersSerializer(new ObjectMapper());
    }

    // -------------------------------------------------------------------------
    // serialize()
    // -------------------------------------------------------------------------

    @Nested
    @DisplayName("serialize()")
    class Serialize {

        @Test
        @DisplayName("returns null for null input")
        void nullInput() {
            assertThat(serializer.serialize(null)).isNull();
        }

        @Test
        @DisplayName("returns null for empty map")
        void emptyMap() {
            assertThat(serializer.serialize(Map.of())).isNull();
        }

        @Test
        @DisplayName("serializes single entry to valid JSON")
        void singleEntry() {
            String result = serializer.serialize(Map.of("X-Trace-Id", "abc-123"));
            assertThat(result).isEqualTo("{\"X-Trace-Id\":\"abc-123\"}");
        }

        @Test
        @DisplayName("serializes values containing '=' without corruption")
        void valueWithEquals() {
            String result = serializer.serialize(Map.of("Authorization", "Bearer abc=xyz=="));
            assertThat(result).contains("Bearer abc=xyz==");

            // Round-trip check
            Map<String, String> back = serializer.deserialize(result);
            assertThat(back).containsEntry("Authorization", "Bearer abc=xyz==");
        }

        @Test
        @DisplayName("serializes values containing ';' without corruption")
        void valueWithSemicolon() {
            String result = serializer.serialize(Map.of("X-Multi", "a;b;c"));
            assertThat(result).contains("a;b;c");

            Map<String, String> back = serializer.deserialize(result);
            assertThat(back).containsEntry("X-Multi", "a;b;c");
        }

        @Test
        @DisplayName("serializes values with spaces and quotes")
        void valueWithSpacesAndQuotes() {
            String result = serializer.serialize(Map.of("User-Agent", "My App \"v1.0\""));
            Map<String, String> back = serializer.deserialize(result);
            assertThat(back).containsEntry("User-Agent", "My App \"v1.0\"");
        }

        @Test
        @DisplayName("round-trip preserves all entries for multi-header map")
        void multipleEntriesRoundTrip() {
            Map<String, String> headers = new LinkedHashMap<>();
            headers.put("Content-Type", "application/json");
            headers.put("X-Correlation-Id", "corr-456");
            headers.put("Authorization", "Bearer token=abc");
            headers.put("X-Custom", "val;with;semis=and=equals");

            String json = serializer.serialize(headers);
            Map<String, String> back = serializer.deserialize(json);

            assertThat(back).containsAllEntriesOf(headers);
        }
    }

    // -------------------------------------------------------------------------
    // deserialize()
    // -------------------------------------------------------------------------

    @Nested
    @DisplayName("deserialize()")
    class Deserialize {

        @Test
        @DisplayName("returns empty map for null input")
        void nullInput() {
            assertThat(serializer.deserialize(null)).isEmpty();
        }

        @Test
        @DisplayName("returns empty map for blank string")
        void blankInput() {
            assertThat(serializer.deserialize("   ")).isEmpty();
        }

        @Test
        @DisplayName("returns empty map for empty string")
        void emptyString() {
            assertThat(serializer.deserialize("")).isEmpty();
        }

        @Test
        @DisplayName("parses valid JSON correctly")
        void validJson() {
            Map<String, String> result = serializer.deserialize(
                    "{\"X-Trace-Id\":\"abc\",\"Content-Type\":\"application/json\"}");

            assertThat(result)
                    .containsEntry("X-Trace-Id", "abc")
                    .containsEntry("Content-Type", "application/json");
        }

        @Test
        @DisplayName("returned map is unmodifiable")
        void returnedMapIsUnmodifiable() {
            Map<String, String> result = serializer.deserialize("{\"k\":\"v\"}");
            assertThatThrownBy(() -> result.put("new", "entry"))
                    .isInstanceOf(UnsupportedOperationException.class);
        }

        // ---- Unreadable values never fail the read ----

        @Test
        @DisplayName("a value that is not JSON is read as the unreadable-headers marker")
        void nonJsonValueIsMarked() {
            assertThat(serializer.deserialize("Content-Type=application/json;X-Id=123;"))
                    .containsOnlyKeys(OutboxHeadersSerializer.UNREADABLE_HEADERS);
        }

        @Test
        @DisplayName("malformed JSON is read as the unreadable-headers marker")
        void malformedJsonIsMarked() {
            assertThat(serializer.deserialize("{\"k\":")).containsOnlyKeys(OutboxHeadersSerializer.UNREADABLE_HEADERS);
        }

        @Test
        @DisplayName("JSON that is not an object is read as the marker; JSON null as no headers")
        void jsonNonObjectIsMarked() {
            assertThat(serializer.deserialize("[\"a\",\"b\"]")).containsOnlyKeys(OutboxHeadersSerializer.UNREADABLE_HEADERS);
            assertThat(serializer.deserialize("null")).isEmpty();
        }
    }

    // -------------------------------------------------------------------------
    // Serialize → Deserialize round trip
    // -------------------------------------------------------------------------

    @Nested
    @DisplayName("round trip")
    class RoundTrip {

        @Test
        @DisplayName("null serializes to null, null deserializes to empty map")
        void nullRoundTrip() {
            String serialized = serializer.serialize(null);
            assertThat(serialized).isNull();
            assertThat(serializer.deserialize(serialized)).isEmpty();
        }

        @Test
        @DisplayName("complex headers survive full round trip")
        void complexHeadersRoundTrip() {
            Map<String, String> original = Map.of(
                    "Authorization", "Bearer eyJhbGc=.eyJzdWI=.SflKxwRJSMeKKF2QT",
                    "X-Forwarded-For", "192.168.1.1;10.0.0.1",
                    "Custom", "value with \"quotes\" and; special=chars"
            );

            String json = serializer.serialize(original);
            Map<String, String> restored = serializer.deserialize(json);

            assertThat(restored).containsAllEntriesOf(original);
        }
    }
}
