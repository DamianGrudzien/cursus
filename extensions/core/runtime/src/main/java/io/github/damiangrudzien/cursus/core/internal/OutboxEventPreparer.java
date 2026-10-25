package io.github.damiangrudzien.cursus.core.internal;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.model.OutboxEventStatus;
import io.github.damiangrudzien.cursus.core.spi.OutboxPayloadTransformer;
import jakarta.enterprise.inject.Instance;

/**
 * Validation and {@link OutboxPayloadTransformer} encoding shared by every storage-specific
 * publish entry point — {@code OutboxService.publish()} (JTA, {@code @Transactional(MANDATORY)})
 * and {@code MongoOutboxService.publish(event, ClientSession)} (Mongo session-based, in the
 * {@code cursus-mongodb} module — MongoDB doesn't participate in JTA, so it needs its own
 * entry point, but the same rules on what a caller is allowed to publish). Extracted here instead
 * of duplicated so the two publish paths can't drift apart.
 */
public final class OutboxEventPreparer {

    private OutboxEventPreparer() {
    }

    /**
     * Fails fast on a required-but-blank field, rather than letting an incomplete event reach
     * the storage layer and surface as an opaque storage-level error far from where the mistake
     * was actually made. Also fails fast on a caller-supplied {@code status}/{@code retryCount}/
     * {@code publishedAt} that isn't the builder's own default: {@link OutboxEvent}'s builder
     * exposes every field (storage implementations need them), but only {@code OutboxProcessor}'s
     * {@code markPublished}/{@code markFailed}/{@code markDead} are supposed to ever set these —
     * a caller passing e.g. {@code status(PUBLISHED)} would silently persist a row claiming
     * delivery that never happened.
     *
     * @throws IllegalArgumentException if any required field is null/blank, a header name is
     *         null/blank, or {@code status}/{@code retryCount}/{@code publishedAt} aren't the
     *         builder's PENDING-event defaults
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
    }

    /**
     * Applies the optional {@link OutboxPayloadTransformer} (e.g. encryption at rest) to a copy,
     * after {@link #validate} has already checked the plaintext payload. The caller's own event
     * object is left untouched.
     *
     * @throws IllegalStateException if a configured transformer returns a null/blank payload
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
