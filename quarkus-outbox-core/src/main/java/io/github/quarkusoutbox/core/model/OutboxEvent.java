package io.github.quarkusoutbox.core.model;

import lombok.Builder;
import lombok.Getter;
import lombok.ToString;

import java.time.Duration;
import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * Represents a single outbox event stored in the outbox table/collection.
 * <p>
 * An OutboxEvent is created within the same transaction as the business operation,
 * ensuring exactly-once delivery semantics between the business data and the event.
 */
@Getter
@Builder
@ToString
public class OutboxEvent {

    /**
     * Unique identifier of the event.
     */
    @Builder.Default
    private final String id = UUID.randomUUID().toString();

    /**
     * Logical type/name of the event (e.g. "OrderCreated", "PaymentProcessed").
     * Used as the Kafka topic name by default (configurable).
     */
    private final String eventType;

    /**
     * The aggregate type this event belongs to (e.g. "Order", "Payment").
     * Can be used to route events to different topics.
     */
    private final String aggregateType;

    /**
     * The identifier of the aggregate root that generated this event.
     * Used as the Kafka message key to preserve ordering per aggregate.
     */
    private final String aggregateId;

    /**
     * Serialized event payload (typically JSON).
     */
    private final String payload;

    /**
     * Optional additional headers/metadata to be forwarded to the message broker.
     */
    @Builder.Default
    private final Map<String, String> headers = Map.of();

    /**
     * Timestamp when the event was created.
     */
    @Builder.Default
    private final Instant createdAt = Instant.now();

    /**
     * Timestamp when the event was successfully published to the broker.
     * Null if not yet published.
     */
    private Instant publishedAt;

    /**
     * Current status of the event.
     */
    @Builder.Default
    private OutboxEventStatus status = OutboxEventStatus.PENDING;

    /**
     * Number of failed publish attempts.
     */
    @Builder.Default
    private int retryCount = 0;

    /**
     * Last error message if publishing failed.
     */
    private String lastError;

    /**
     * Next retry to send message after failed attempt.
     * */
    private Instant nextRetryAt;

    // ---- State transitions ----

    public void markPublished() {
        this.status = OutboxEventStatus.PUBLISHED;
        this.publishedAt = Instant.now();
    }

    // Clamped so a pathologically high outbox.retry.max-attempts can't overflow the
    // multiplication below (Duration.multipliedBy throws ArithmeticException on overflow).
    private static final int MAX_BACKOFF_EXPONENT = 20;

    public void markFailed(String errorMessage, Duration baseDelay) {
        int exponent = Math.min(retryCount, MAX_BACKOFF_EXPONENT);
        this.nextRetryAt = Instant.now().plus(baseDelay.multipliedBy((long) Math.pow(2, exponent)));
        this.retryCount++;
        this.lastError = errorMessage;
        this.status = OutboxEventStatus.FAILED;
    }

    public void resetToPending() {
        this.status = OutboxEventStatus.PENDING;
    }

    public boolean isPending() {
        return OutboxEventStatus.PENDING == this.status;
    }

    public boolean isFailed() {
        return OutboxEventStatus.FAILED == this.status;
    }

    public void markDead() {
        this.status = OutboxEventStatus.DEAD;
    }
}
