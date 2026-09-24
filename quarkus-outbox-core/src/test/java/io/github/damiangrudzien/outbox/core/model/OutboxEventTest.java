package io.github.damiangrudzien.outbox.core.model;

import org.junit.jupiter.api.Test;

import java.time.Duration;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Regression coverage for {@link OutboxEvent#markFailed}'s truncation of {@code lastError} — a
 * failure message can be an entire exception chain's worth of text, and this caps it so a single
 * pathological failure doesn't bloat every retry's persisted row indefinitely.
 */
class OutboxEventTest {

    private OutboxEvent.OutboxEventBuilder pendingEvent() {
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
}
