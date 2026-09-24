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
        service = new OutboxService(repository);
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
}
