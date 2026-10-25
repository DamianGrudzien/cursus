package io.github.damiangrudzien.cursus.core.service;

import io.github.damiangrudzien.cursus.core.internal.tracing.OutboxTracing;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.model.OutboxEventStatus;
import io.github.damiangrudzien.cursus.core.spi.OutboxPayloadTransformer;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.HashMap;
import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Regression coverage for the validation {@code OutboxService.publish()} applies
 * ({@code OutboxEventPreparer.validate}): it rejects a caller-supplied
 * {@code status}/{@code retryCount}/{@code publishedAt} — {@link OutboxEvent}'s builder
 * exposes every field, including ones only {@code OutboxProcessor}'s {@code mark*()} methods are
 * meant to set, so this is the one place that catches a caller accidentally (or maliciously)
 * publishing an event that already claims to be PUBLISHED/FAILED/DEAD.
 * <p>
 * Plain JUnit, not {@code @QuarkusTest}: {@code publish()}'s {@code @Transactional(MANDATORY)}
 * annotation is inert without a real CDI/Narayana interceptor — the MANDATORY-transaction
 * behavior itself is covered separately by {@code OutboxServicePublishTransactionIT} in
 * {@code cursus-integration-tests}, which needs a real container for exactly that reason.
 */
class OutboxServiceTest {

    private OutboxRepositoryMock repository;
    private OutboxService service;

    @BeforeEach
    void setUp() {
        repository = new OutboxRepositoryMock();
        service = new OutboxService(repository, InstanceMocks.of(null));
    }

    private OutboxEvent.Builder validEvent() {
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
        service = new OutboxService(repository, InstanceMocks.of(new ReversingPayloadTransformer()));
        OutboxEvent event = validEvent().id("E1").payload("{\"secret\":1}").build();

        service.publish(event);

        assertThat(repository.get("E1").getPayload()).isEqualTo("}1:\"terces\"{");
        assertThat(event.getPayload()).isEqualTo("{\"secret\":1}");
    }

    @Test
    void givenAHeaderWithoutAName_whenPublishing_thenThrows() {
        Map<String, String> headers = new HashMap<>();
        headers.put(null, "value");
        OutboxEvent event = validEvent().headers(headers).build();

        assertThatThrownBy(() -> service.publish(event))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("headers must not contain a null or blank name");
    }

    @Test
    void givenTracing_whenPublishing_thenTheCapturedEventIsStored() {
        OutboxTracing capturing = new OutboxTracing() {
            @Override
            public OutboxEvent capture(OutboxEvent event) {
                return OutboxEvent.builder().id(event.getId()).eventType(event.getEventType())
                        .aggregateType(event.getAggregateType()).aggregateId(event.getAggregateId())
                        .payload(event.getPayload()).headers(Map.of("traceparent", "captured")).build();
            }

            @Override
            public Send startSend(OutboxEvent event) {
                throw new UnsupportedOperationException();
            }
        };
        service = new OutboxService(repository, InstanceMocks.of(null), capturing);

        service.publish(validEvent().id("T1").build());

        assertThat(repository.get("T1").getHeaders()).containsEntry("traceparent", "captured");
    }

    @Test
    void givenPayloadTransformerReturningBlank_whenPublishing_thenThrowsInsteadOfStoringAnEmptyPayload() {
        service = new OutboxService(repository, InstanceMocks.of(new OutboxPayloadTransformer() {
            @Override public String encode(OutboxEvent event) { return " "; }
            @Override public String decode(OutboxEvent storedEvent) { return storedEvent.getPayload(); }
        }));

        assertThatThrownBy(() -> service.publish(validEvent().build()))
                .isInstanceOf(IllegalStateException.class)
                .hasMessageContaining("null or blank");
    }
}
