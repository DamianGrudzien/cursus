package io.github.damiangrudzien.outbox.core.service;

import io.github.damiangrudzien.outbox.core.model.OutboxEvent;
import io.github.damiangrudzien.outbox.core.model.OutboxEventStatus;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression coverage for {@code OutboxService.validate}'s rejection of a caller-supplied
 * {@code status}/{@code retryCount}/{@code publishedAt} — {@link OutboxEvent}'s generated builder
 * exposes every field, including ones only {@code OutboxProcessor}'s {@code mark*()} methods are
 * meant to set, so this is the one place that catches a caller accidentally (or maliciously)
 * publishing an event that already claims to be PUBLISHED/FAILED/DEAD.
 * <p>
 * Plain JUnit, not {@code @QuarkusTest}: {@code publish()}'s {@code @Transactional(MANDATORY)}
 * annotation is inert without a real CDI/Narayana interceptor — the MANDATORY-transaction
 * behavior itself is covered separately by {@code OutboxServicePublishTransactionIT} in
 * {@code quarkus-outbox-integration-tests}, which needs a real container for exactly that reason.
 */
class OutboxServiceTest {

    private OutboxRepositoryMock repository;
    private OutboxService service;

    @BeforeEach
    void setUp() {
        repository = new OutboxRepositoryMock();
        service = new OutboxService(repository, InstanceMocks.of(null));
    }

    private OutboxEvent.OutboxEventBuilder validEvent() {
        return OutboxEvent.builder()
                .eventType("OrderCreated")
                .aggregateType("Order")
                .aggregateId("agg-1")
                .payload("{}");
    }

    @Test
    void givenValidEvent_whenPublishing_thenSucceeds() {
        assertThatCode(() -> service.publish(validEvent().build())).doesNotThrowAnyException();
    }

    @Test
    void givenNonPendingStatus_whenPublishing_thenThrows() {
        OutboxEvent event = validEvent().status(OutboxEventStatus.PUBLISHED).build();

        assertThatThrownBy(() -> service.publish(event))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("status");
    }

    @Test
    void givenNonZeroRetryCount_whenPublishing_thenThrows() {
        OutboxEvent event = validEvent().retryCount(3).build();

        assertThatThrownBy(() -> service.publish(event))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("retryCount");
    }

    @Test
    void givenNonNullPublishedAt_whenPublishing_thenThrows() {
        OutboxEvent event = validEvent().publishedAt(Instant.now()).build();

        assertThatThrownBy(() -> service.publish(event))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("publishedAt");
    }

    @Test
    void givenBlankEventType_whenPublishing_thenThrows() {
        OutboxEvent event = validEvent().eventType(" ").build();

        assertThatThrownBy(() -> service.publish(event))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("eventType");
    }

    // -------------------------------------------------------------------------
    // OutboxPayloadTransformer (encryption at rest)
    // -------------------------------------------------------------------------

    @Test
    void givenPayloadTransformer_whenPublishing_thenTheEncodedPayloadIsStoredAndTheCallersEventIsUntouched() {
        service = new OutboxService(repository, InstanceMocks.of(new ReversingTransformer()));
        OutboxEvent event = validEvent().id("E1").payload("{\"secret\":1}").build();

        service.publish(event);

        org.assertj.core.api.Assertions.assertThat(repository.get("E1").getPayload()).isEqualTo("}1:\"terces\"{");
        org.assertj.core.api.Assertions.assertThat(event.getPayload()).isEqualTo("{\"secret\":1}");
    }

    @Test
    void givenPayloadTransformerReturningBlank_whenPublishing_thenThrowsInsteadOfStoringAnEmptyPayload() {
        service = new OutboxService(repository, InstanceMocks.of(new io.github.damiangrudzien.outbox.core.spi.OutboxPayloadTransformer() {
            @Override public String encode(OutboxEvent event) { return " "; }
            @Override public String decode(OutboxEvent storedEvent) { return storedEvent.getPayload(); }
        }));

        assertThatThrownBy(() -> service.publish(validEvent().build()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("null or blank");
    }

    /** Reverses the payload: trivially reversible, and obviously different from the input. */
    static class ReversingTransformer implements io.github.damiangrudzien.outbox.core.spi.OutboxPayloadTransformer {
        @Override
        public String encode(OutboxEvent event) {
            return new StringBuilder(event.getPayload()).reverse().toString();
        }

        @Override
        public String decode(OutboxEvent storedEvent) {
            return new StringBuilder(storedEvent.getPayload()).reverse().toString();
        }
    }
}
