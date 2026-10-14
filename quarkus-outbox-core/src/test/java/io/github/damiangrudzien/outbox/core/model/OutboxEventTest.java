package io.github.damiangrudzien.outbox.core.model;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * {@link OutboxEvent}: the builder defaults, the defensive copy of headers, a {@code toString()}
 * that can't leak the payload or header values into logs, and {@link OutboxEvent#markFailed}'s
 * truncation of {@code lastError} — a failure message can be an entire exception chain's worth of
 * text, and this caps it so a single pathological failure doesn't bloat every retry's row.
 */
class OutboxEventTest {

    private OutboxEvent.Builder pendingEvent() {
        return OutboxEvent.builder()
                .eventType("OrderCreated")
                .aggregateType("Order")
                .aggregateId("agg-1")
                .payload("{}");
    }

    @Test
    void givenLongErrorMessage_whenMarkingFailed_thenLastErrorIsTruncatedTo2000Chars() {
        OutboxEvent event = pendingEvent().build();
        String longMessage = "x".repeat(3000);

        event.markFailed(longMessage, Duration.ZERO);

        assertThat(event.getLastError()).hasSize(2000).isEqualTo("x".repeat(2000));
    }

    @Test
    void givenShortErrorMessage_whenMarkingFailed_thenLastErrorIsStoredVerbatim() {
        OutboxEvent event = pendingEvent().build();

        event.markFailed("boom", Duration.ZERO);

        assertThat(event.getLastError()).isEqualTo("boom");
    }

    @Test
    void givenNullErrorMessage_whenMarkingFailed_thenLastErrorIsNull() {
        OutboxEvent event = pendingEvent().build();

        event.markFailed(null, Duration.ZERO);

        assertThat(event.getLastError()).isNull();
    }

    @Test
    void givenOnlyTheEventFields_whenBuilding_thenTheLifecycleFieldsHaveTheirDefaults() {
        Instant before = Instant.now();
        OutboxEvent event = pendingEvent().build();

        assertThat(event.getId()).hasSize(36);
        assertThat(event.getCreatedAt()).isBetween(before, Instant.now());
        assertThat(event.getStatus()).isEqualTo(OutboxEventStatus.PENDING);
        assertThat(event.getRetryCount()).isZero();
        assertThat(event.getHeaders()).isEmpty();
        assertThat(event.getPublishedAt()).isNull();
        assertThat(event.getLastError()).isNull();
        assertThat(event.getNextRetryAt()).isNull();
        assertThat(pendingEvent().build().getId()).isNotEqualTo(event.getId());
    }

    @Test
    void givenHeaders_whenBuilding_thenTheEventKeepsAnUnmodifiableCopy() {
        Map<String, String> headers = new HashMap<>(Map.of("X-Trace", "abc"));
        OutboxEvent event = pendingEvent().headers(headers).build();

        headers.put("X-Late", "added after build");

        assertThat(event.getHeaders()).containsExactly(Map.entry("X-Trace", "abc"));
        assertThatThrownBy(() -> event.getHeaders().put("X", "y")).isInstanceOf(UnsupportedOperationException.class);
        assertThat(pendingEvent().headers(null).build().getHeaders()).isEmpty();
    }

    @Test
    void givenSensitivePayloadAndHeaderValues_whenLogged_thenToStringLeavesThemOut() {
        OutboxEvent event = pendingEvent().payload("{\"iban\":\"PL61109010140000071219812874\"}")
                .headers(Map.of("Authorization", "Bearer secret-token")).build();

        assertThat(event.toString())
                .contains(event.getId(), "OrderCreated", "agg-1", "Authorization", "payloadLength=39")
                .doesNotContain("PL61109010140000071219812874", "secret-token");
    }
}
