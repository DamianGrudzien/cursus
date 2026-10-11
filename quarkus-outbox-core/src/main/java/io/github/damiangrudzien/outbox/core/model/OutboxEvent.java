package io.github.damiangrudzien.outbox.core.model;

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
 * An {@code OutboxEvent} is created within the same transaction as the business operation
 * (via {@code OutboxService.publish()}), so the outbox row and the business write commit or
 * roll back together. This is the sole authority for outbox event state transitions: the
 * {@code markPublished}/{@code markFailed}/{@code markDead} methods below compute every field
 * change a transition implies, and {@code OutboxProcessor} calls them accordingly; storage
 * implementations of {@code OutboxRepository} only ever persist the state already computed
 * here, they never decide transitions themselves.
 * <p>
 * Lifecycle: {@code PENDING → PROCESSING → PUBLISHED}, with {@code PROCESSING → FAILED → DEAD}
 * on repeated failure, and {@code PROCESSING → PENDING} on lease expiry (crash recovery, handled
 * by the repository) or when {@code OutboxProcessor} releases the never-sent remainder of a
 * multi-event claim ({@link #resetToPending()}). See
 * {@link OutboxEventStatus} for what each status means.
 * <p>
 * Instances are built via the generated {@link OutboxEventBuilder} ({@code OutboxEvent.builder()});
 * fields without an explicit value default to a random {@code id}, an empty {@code headers} map,
 * {@code createdAt = now}, and {@code status = PENDING}.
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
     * Timestamp when the event was created, from the application's clock.
     * <p>
     * Metadata only as far as ordering is concerned: the order of one aggregate's events is their
     * insertion order (the JDBC repository's database-assigned {@code seq} column), so clock skew
     * between instances, or a caller-supplied value, can't reorder an aggregate's delivery. It
     * still decides which aggregates a claim serves first, and drives latency metrics and cleanup
     * of DEAD events.
     */
    @Builder.Default
    private final Instant createdAt = Instant.now();

    /**
     * Timestamp when the event was successfully published to the broker.
     * Null until {@link #markPublished()} is called; a DEAD event never gets one, since it
     * was, by definition, never delivered.
     */
    private Instant publishedAt;

    /**
     * Current status of the event. See {@link OutboxEventStatus} for the full lifecycle.
     */
    @Builder.Default
    private OutboxEventStatus status = OutboxEventStatus.PENDING;

    /**
     * Number of failed publish attempts so far. Incremented by {@link #markFailed(String, Duration)};
     * once it reaches {@code quarkus.outbox.retry.max-attempts}, {@code OutboxProcessor} calls
     * {@link #markDead()} instead of scheduling another retry.
     */
    @Builder.Default
    private int retryCount = 0;

    /**
     * Message of the most recent publish failure, as set by {@link #markFailed(String, Duration)}.
     * Null until the first failure; retained (not cleared) through a subsequent {@code DEAD}
     * transition so the last failure reason stays available for the {@code OutboxDeadEvent}
     * fired on death.
     */
    private String lastError;

    /**
     * Earliest instant at which a {@code FAILED} event becomes eligible to be reclaimed for
     * another retry attempt, computed by {@link #markFailed(String, Duration)} using exponential
     * backoff from the configured {@code quarkus.outbox.retry.base-delay}. Null until the first failure;
     * repositories are expected to only return {@code FAILED} events whose {@code nextRetryAt}
     * has already elapsed from {@code OutboxRepository.findFailedEvents(int, int)}.
     */
    private Instant nextRetryAt;

    /**
     * Transitions this event to {@code PUBLISHED} and stamps {@link #getPublishedAt()} with the
     * current time. Called by {@code OutboxProcessor} exactly once, after the configured
     * {@code OutboxEventPublisher} has confirmed delivery.
     */
    public void markPublished() {
        this.status = OutboxEventStatus.PUBLISHED;
        this.publishedAt = Instant.now();
    }

    private static final int MAX_BACKOFF_EXPONENT = 20;

    // A publish failure's message can be an entire exception chain's worth of text (e.g. Kafka's
    // ExecutionException often wraps several causes' messages together) — capped so a single
    // pathological failure doesn't bloat every retry's UPDATE, and so an admin UI/log rendering
    // lastError has a predictable upper bound.
    private static final int MAX_LAST_ERROR_LENGTH = 2000;

    /**
     * Transitions this event to {@code FAILED} after an unsuccessful publish attempt: records
     * {@code errorMessage} as {@link #getLastError()} (truncated to
     * {@value #MAX_LAST_ERROR_LENGTH} characters if longer), increments {@link #getRetryCount()},
     * and computes {@link #getNextRetryAt()} as {@code now + baseDelay * 2^retryCount}
     * (exponential backoff, exponent capped at 20 to avoid overflowing
     * {@link Duration#multipliedBy(long)} for a very large {@code quarkus.outbox.retry.max-attempts}).
     * <p>
     * Called by {@code OutboxProcessor} for every failed attempt, including the one that pushes
     * {@link #getRetryCount()} to {@code quarkus.outbox.retry.max-attempts} — the caller is responsible
     * for calling {@link #markDead()} afterwards in that case; this method never transitions
     * straight to {@code DEAD} itself.
     *
     * @param errorMessage description of the failure; truncated before being stored as
     *                     {@link #getLastError()} if longer than {@value #MAX_LAST_ERROR_LENGTH}
     *                     characters
     * @param baseDelay    base backoff delay ({@code quarkus.outbox.retry.base-delay}) before exponential
     *                     scaling
     */
    public void markFailed(String errorMessage, Duration baseDelay) {
        int exponent = Math.min(retryCount, MAX_BACKOFF_EXPONENT);
        this.nextRetryAt = Instant.now().plus(baseDelay.multipliedBy((long) Math.pow(2, exponent)));
        this.retryCount++;
        this.lastError = errorMessage != null && errorMessage.length() > MAX_LAST_ERROR_LENGTH
                ? errorMessage.substring(0, MAX_LAST_ERROR_LENGTH)
                : errorMessage;
        this.status = OutboxEventStatus.FAILED;
    }

    /**
     * Transitions this event back to {@code PENDING} without touching any other field.
     * <p>
     * Models the {@code PROCESSING → PENDING} transition at the domain level. Used by
     * {@code OutboxProcessor} to release the unpublished remainder of a multi-event claim (see
     * {@code quarkus.outbox.ordering.max-events-per-aggregate}) after an earlier event of the same
     * aggregate failed or the cycle ran out of publish budget — those events were never handed to
     * the publisher, so no retry is counted. Also available to repository implementations that
     * recover stale locks by loading, mutating and re-saving an {@code OutboxEvent}; the built-in
     * {@code JdbcOutboxRepository} instead resets stale leases with a single bulk {@code UPDATE}.
     */
    public void resetToPending() {
        this.status = OutboxEventStatus.PENDING;
    }

    /**
     * @return {@code true} if {@link #getStatus()} is {@code PENDING}
     */
    public boolean isPending() {
        return OutboxEventStatus.PENDING == this.status;
    }

    /**
     * @return {@code true} if {@link #getStatus()} is {@code FAILED}
     */
    public boolean isFailed() {
        return OutboxEventStatus.FAILED == this.status;
    }

    /**
     * Transitions this event to {@code DEAD}, without touching {@link #getRetryCount()} or
     * {@link #getLastError()} (both already reflect the final failed attempt from the preceding
     * {@link #markFailed(String, Duration)} call). Called by {@code OutboxProcessor} once
     * {@link #getRetryCount()} reaches {@code quarkus.outbox.retry.max-attempts}; a {@code DEAD} event is
     * never retried automatically and requires manual intervention or a dead-letter process.
     */
    public void markDead() {
        this.status = OutboxEventStatus.DEAD;
    }

    /**
     * A copy of this event with a different payload and every other field — including the
     * current status, retry count and timestamps — unchanged. Used to apply an
     * {@code OutboxPayloadTransformer}: the repository stores an encoded copy and the publisher
     * receives a decoded copy, while the original object keeps its own payload and remains the one
     * whose status {@code OutboxProcessor} updates.
     *
     * @param newPayload the payload for the copy
     * @return a new, independent {@code OutboxEvent}
     */
    public OutboxEvent withPayload(String newPayload) {
        return OutboxEvent.builder()
                .id(id)
                .eventType(eventType)
                .aggregateType(aggregateType)
                .aggregateId(aggregateId)
                .payload(newPayload)
                .headers(headers)
                .createdAt(createdAt)
                .publishedAt(publishedAt)
                .status(status)
                .retryCount(retryCount)
                .lastError(lastError)
                .nextRetryAt(nextRetryAt)
                .build();
    }
}
