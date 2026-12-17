package io.github.damiangrudzien.cursus.core.internal;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.model.OutboxEventStatus;
import io.github.damiangrudzien.cursus.core.spi.OutboxPayloadTransformer;
import jakarta.enterprise.inject.Instance;

/**
 * Validation and payload encoding shared by {@code OutboxService.publish()} and
 * {@code MongoOutboxService.publish()}, so that the two entry points can't drift apart.
 */
public final class OutboxEventPreparer {

    private OutboxEventPreparer() {
    }

    /**
     * Rejects a blank required field, and a lifecycle field set by the caller: the builder exposes
     * those for storage implementations, and {@code status(PUBLISHED)} would store a row claiming a
     * delivery that never happened.
     *
     * @throws IllegalArgumentException if the event is not a complete, fresh {@code PENDING} one
     */
    public static void validate(OutboxEvent event) {
        requireNonBlank(event.getEventType(), "eventType");
        requireNonBlank(event.getAggregateType(), "aggregateType");
        requireNonBlank(event.getAggregateId(), "aggregateId");
        requireNonBlank(event.getPayload(), "payload");
        // A null name can't be stored (JSON, BSON) or sent as a broker header.
        if (event.getHeaders().keySet().stream().anyMatch(name -> name == null || name.isBlank())) {
            throw new IllegalArgumentException("OutboxEvent.headers must not contain a null or blank name");
        }

        if (event.getStatus() != OutboxEventStatus.PENDING) {
            throw new IllegalArgumentException(
                    "OutboxEvent.status must be PENDING when published, but was: " + event.getStatus()
                            + " — only OutboxProcessor's mark*() methods are meant to change it");
        }
        if (event.getRetryCount() != 0) {
            throw new IllegalArgumentException(
                    "OutboxEvent.retryCount must be 0 when published, but was: " + event.getRetryCount());
        }
        if (event.getPublishedAt() != null) {
            throw new IllegalArgumentException("OutboxEvent.publishedAt must be null when published");
        }
        if (event.getLastError() != null) {
            throw new IllegalArgumentException("OutboxEvent.lastError must be null when published");
        }
        if (event.getNextRetryAt() != null) {
            throw new IllegalArgumentException("OutboxEvent.nextRetryAt must be null when published");
        }
    }

    /**
     * Applies the optional {@link OutboxPayloadTransformer} to a copy of the event.
     *
     * @throws IllegalStateException if the transformer returns a blank payload
     */
    public static OutboxEvent encode(OutboxEvent event, Instance<OutboxPayloadTransformer> payloadTransformer) {
        if (payloadTransformer.isUnsatisfied()) return event;

        String encoded = payloadTransformer.get().encode(event);
        if (encoded == null || encoded.isBlank()) {
            throw new IllegalStateException("OutboxPayloadTransformer.encode() returned a null or blank payload "
                    + "for event " + event.getId() + " (type " + event.getEventType() + ")");
        }
        return event.withPayload(encoded);
    }

    private static void requireNonBlank(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("OutboxEvent." + fieldName + " must not be null or blank");
        }
    }
}
