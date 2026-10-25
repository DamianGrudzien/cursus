package io.github.damiangrudzien.cursus.core.model;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * Represents a single outbox event stored in the outbox table/collection.
 * <p>
 * An {@code OutboxEvent} is created within the same transaction as the business operation
 * (via {@code OutboxService.publish()}), so the outbox row and the business write commit or
 * roll back together. Build one with {@link #builder()}; an application sets the event fields —
 * {@code eventType}, {@code aggregateType}, {@code aggregateId}, {@code payload}, optionally
 * {@code id}, {@code headers} and {@code createdAt} — and leaves everything else to the library.
 * Unset fields default to a random {@code id}, no {@code headers}, {@code createdAt = now} and
 * {@code status = PENDING}.
 * <p>
 * This class is the sole authority for state transitions: the {@code markPublished}/
 * {@code markFailed}/{@code markDead}/{@code resetToPending} methods compute every field change a
 * transition implies. They are called by the library's processor and by storage implementations
 * ({@code OutboxRepository}), which only ever persist the state computed here — <b>application
 * code must not call them</b>, and {@code OutboxService.publish()} rejects an event that isn't a
 * fresh {@code PENDING} one.
 * <p>
 * Lifecycle: {@code PENDING → PROCESSING → PUBLISHED}, with {@code PROCESSING → FAILED → DEAD}
 * on repeated failure, and {@code PROCESSING → PENDING} on lease expiry (crash recovery, handled
 * by the repository) or when the processor releases the never-sent remainder of a multi-event
 * claim ({@link #resetToPending()}). See {@link OutboxEventStatus} for what each status means.
 * <p>
 * Not thread-safe; identity-based {@code equals}/{@code hashCode}. {@link #toString()} leaves out
 * the payload and header values, so logging an event can't leak them.
 */
public class OutboxEvent {

    // A publish failure's message can be an entire exception chain's worth of text (e.g. Kafka's
    // ExecutionException often wraps several causes' messages together) — capped so a single
    // pathological failure doesn't bloat every retry's UPDATE, and so an admin UI/log rendering
    // lastError has a predictable upper bound.
    private static final int MAX_LAST_ERROR_LENGTH = 2000;

    private final String id;
    private final String eventType;
    private final String aggregateType;
    private final String aggregateId;
    private final String payload;
    private final Map<String, String> headers;
    private final Instant createdAt;
    private Instant publishedAt;
    private OutboxEventStatus status;
    private int retryCount;
    private String lastError;
    private Instant nextRetryAt;

    private OutboxEvent(Builder builder) {
        this.id = builder.id != null ? builder.id : UUID.randomUUID().toString();
        this.eventType = builder.eventType;
        this.aggregateType = builder.aggregateType;
        this.aggregateId = builder.aggregateId;
        this.payload = builder.payload;
        this.headers = builder.headers;
        this.createdAt = builder.createdAt != null ? builder.createdAt : Instant.now();
        this.publishedAt = builder.publishedAt;
        this.status = builder.status != null ? builder.status : OutboxEventStatus.PENDING;
        this.retryCount = builder.retryCount;
        this.lastError = builder.lastError;
        this.nextRetryAt = builder.nextRetryAt;
    }

    /**
     * @return a builder for a new event
     */
    public static Builder builder() {
        return new Builder();
    }

    /**
     * @return the unique identifier of the event (a random UUID unless one was set)
     */
    public String getId() {
        return id;
    }

    /**
     * @return the logical type/name of the event (e.g. "OrderCreated", "PaymentProcessed") — the
     *         Kafka topic or the RabbitMQ routing key by default
     */
    public String getEventType() {
        return eventType;
    }

    /**
     * @return the aggregate type the event belongs to (e.g. "Order", "Payment"); can route events
     *         to different topics or routing keys
     */
    public String getAggregateType() {
        return aggregateType;
    }

    /**
     * @return the identifier of the aggregate root that generated the event — the Kafka message
     *         key (the {@code outbox-aggregate-id} header on RabbitMQ), and the unit of delivery order
     */
    public String getAggregateId() {
        return aggregateId;
    }

    /**
     * @return the serialized event payload (typically JSON), as given — or as stored, encoded by
     *         an {@code OutboxPayloadTransformer}, for an event read back from storage
     */
    public String getPayload() {
        return payload;
    }

    /**
     * @return the additional headers forwarded to the message broker; unmodifiable, never
     *         {@code null}
     */
    public Map<String, String> getHeaders() {
        return headers;
    }

    /**
     * Metadata as far as ordering is concerned: the order of one aggregate's events is their
     * insertion order (a storage-assigned sequence), so clock skew between instances, or a
     * caller-supplied value, can't reorder an aggregate's delivery. It still decides which
     * aggregates a claim serves first, and drives latency metrics and cleanup of DEAD events.
     *
     * @return when the event was created, from the application's clock
     */
    public Instant getCreatedAt() {
        return createdAt;
    }

    /**
     * @return when the event was published to the broker; {@code null} until
     *         {@link #markPublished()} — a DEAD event never gets one
     */
    public Instant getPublishedAt() {
        return publishedAt;
    }

    /**
     * @return the current status; see {@link OutboxEventStatus} for the lifecycle
     */
    public OutboxEventStatus getStatus() {
        return status;
    }

    /**
     * Incremented by {@link #markFailed(String, Duration)}; once it reaches
     * {@code quarkus.cursus.retry.max-attempts}, the processor calls {@link #markDead()} instead
     * of scheduling another retry.
     *
     * @return the number of failed publish attempts so far
     */
    public int getRetryCount() {
        return retryCount;
    }

    /**
     * Retained through the {@code DEAD} transition, so the last failure reason stays available to
     * {@code OutboxDeadEvent} observers.
     *
     * @return the message of the most recent publish failure; {@code null} until the first one
     */
    public String getLastError() {
        return lastError;
    }

    /**
     * Set by {@link #markFailed(String, Duration)} from the processor's backoff
     * ({@code quarkus.cursus.retry.base-delay}, capped by {@code quarkus.cursus.retry.max-delay});
     * repositories only return {@code FAILED} events whose
     * {@code nextRetryAt} has passed from {@code OutboxRepository.findFailedEvents(int, int)}.
     *
     * @return the earliest instant a {@code FAILED} event may be retried; {@code null} until the
     *         first failure
     */
    public Instant getNextRetryAt() {
        return nextRetryAt;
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
     * Transitions this event to {@code PUBLISHED} and stamps {@link #getPublishedAt()} with the
     * current time. Called by the processor exactly once, after the configured
     * {@code OutboxEventPublisher} has confirmed delivery. Not for application code.
     */
    public void markPublished() {
        this.status = OutboxEventStatus.PUBLISHED;
        this.publishedAt = Instant.now();
    }

    /**
     * Transitions this event to {@code FAILED} after an unsuccessful publish attempt: records
     * {@code errorMessage} as {@link #getLastError()} (truncated to
     * {@value #MAX_LAST_ERROR_LENGTH} characters if longer), increments {@link #getRetryCount()},
     * and sets {@link #getNextRetryAt()} to {@code now + retryDelay}. The backoff policy
     * (exponential from {@code quarkus.cursus.retry.base-delay}, capped by
     * {@code quarkus.cursus.retry.max-delay}) is the processor's, not this class's.
     * <p>
     * Called by the processor for every failed attempt, including the one that pushes
     * {@link #getRetryCount()} to {@code quarkus.cursus.retry.max-attempts} — the caller is
     * responsible for calling {@link #markDead()} afterwards in that case; this method never
     * transitions straight to {@code DEAD} itself. Not for application code.
     *
     * @param errorMessage description of the failure; truncated before being stored as
     *                     {@link #getLastError()} if longer than {@value #MAX_LAST_ERROR_LENGTH}
     *                     characters
     * @param retryDelay   how long to wait before the next attempt
     */
    public void markFailed(String errorMessage, Duration retryDelay) {
        this.nextRetryAt = Instant.now().plus(retryDelay);
        this.retryCount++;
        this.lastError = errorMessage != null && errorMessage.length() > MAX_LAST_ERROR_LENGTH
                ? errorMessage.substring(0, MAX_LAST_ERROR_LENGTH)
                : errorMessage;
        this.status = OutboxEventStatus.FAILED;
    }

    /**
     * Transitions this event back to {@code PENDING} without touching any other field.
     * <p>
     * Models the {@code PROCESSING → PENDING} transition at the domain level. Used by the
     * processor to release the unpublished remainder of a multi-event claim (see
     * {@code quarkus.cursus.ordering.max-events-per-aggregate}) after an earlier event of the same
     * aggregate failed or the cycle ran out of publish budget — those events were never handed to
     * the publisher, so no retry is counted. Also available to repository implementations that
     * recover stale locks by loading, mutating and re-saving an {@code OutboxEvent}; the built-in
     * repositories reset stale leases with a single bulk update instead. Not for application code.
     */
    public void resetToPending() {
        this.status = OutboxEventStatus.PENDING;
    }

    /**
     * Transitions this event to {@code DEAD}, without touching {@link #getRetryCount()} or
     * {@link #getLastError()} (both already reflect the final failed attempt from the preceding
     * {@link #markFailed(String, Duration)} call). Called by the processor once
     * {@link #getRetryCount()} reaches {@code quarkus.cursus.retry.max-attempts}; a {@code DEAD}
     * event is never retried automatically and requires manual intervention or a dead-letter
     * process. Not for application code.
     */
    public void markDead() {
        this.status = OutboxEventStatus.DEAD;
    }

    /**
     * A copy of this event with a different payload and every other field — including the
     * current status, retry count and timestamps — unchanged. Used to apply an
     * {@code OutboxPayloadTransformer}: the repository stores an encoded copy and the publisher
     * receives a decoded copy, while the original object keeps its own payload and remains the one
     * whose status the processor updates.
     *
     * @param newPayload the payload for the copy
     * @return a new, independent {@code OutboxEvent}
     */
    public OutboxEvent withPayload(String newPayload) {
        return builder()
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

    /**
     * Everything but the payload and the header values, which may hold personal data or secrets.
     */
    @Override
    public String toString() {
        return "OutboxEvent{id=" + id
                + ", eventType=" + eventType
                + ", aggregateType=" + aggregateType
                + ", aggregateId=" + aggregateId
                + ", status=" + status
                + ", retryCount=" + retryCount
                + ", createdAt=" + createdAt
                + ", publishedAt=" + publishedAt
                + ", nextRetryAt=" + nextRetryAt
                + ", lastError=" + lastError
                + ", payloadLength=" + (payload != null ? payload.length() : 0)
                + ", headerNames=" + headers.keySet()
                + '}';
    }

    /**
     * Builder for {@link OutboxEvent}. Applications set the event fields ({@code eventType},
     * {@code aggregateType}, {@code aggregateId}, {@code payload}, and optionally {@code id},
     * {@code headers}, {@code createdAt}); the lifecycle fields ({@code status},
     * {@code retryCount}, {@code lastError}, {@code publishedAt}, {@code nextRetryAt}) are for
     * storage implementations recreating a stored event, and {@code OutboxService.publish()}
     * rejects an event that sets them.
     */
    public static final class Builder {

        private String id;
        private String eventType;
        private String aggregateType;
        private String aggregateId;
        private String payload;
        private Map<String, String> headers = Map.of();
        private Instant createdAt;
        private Instant publishedAt;
        private OutboxEventStatus status;
        private int retryCount;
        private String lastError;
        private Instant nextRetryAt;

        private Builder() {
        }

        /**
         * @param id the event id; a random UUID if not set. Unique, and at most 36 characters
         *           with the JDBC storage (a UUID's length) — the column is {@code VARCHAR(36)}
         * @return this builder
         */
        public Builder id(String id) {
            this.id = id;
            return this;
        }

        /**
         * @param eventType the logical event type, e.g. "OrderCreated"
         * @return this builder
         */
        public Builder eventType(String eventType) {
            this.eventType = eventType;
            return this;
        }

        /**
         * @param aggregateType the aggregate type, e.g. "Order"
         * @return this builder
         */
        public Builder aggregateType(String aggregateType) {
            this.aggregateType = aggregateType;
            return this;
        }

        /**
         * @param aggregateId the aggregate id — events of one aggregate are delivered in order
         * @return this builder
         */
        public Builder aggregateId(String aggregateId) {
            this.aggregateId = aggregateId;
            return this;
        }

        /**
         * @param payload the serialized payload (typically JSON)
         * @return this builder
         */
        public Builder payload(String payload) {
            this.payload = payload;
            return this;
        }

        /**
         * @param headers headers forwarded to the broker; copied, {@code null} means none
         * @return this builder
         */
        public Builder headers(Map<String, String> headers) {
            this.headers = headers == null || headers.isEmpty()
                    ? Map.of()
                    : Collections.unmodifiableMap(new LinkedHashMap<>(headers));
            return this;
        }

        /**
         * @param createdAt the creation time; now if not set
         * @return this builder
         */
        public Builder createdAt(Instant createdAt) {
            this.createdAt = createdAt;
            return this;
        }

        /**
         * @param publishedAt the publication time — for storage implementations
         * @return this builder
         */
        public Builder publishedAt(Instant publishedAt) {
            this.publishedAt = publishedAt;
            return this;
        }

        /**
         * @param status the status; {@code PENDING} if not set — other values are for storage
         *               implementations
         * @return this builder
         */
        public Builder status(OutboxEventStatus status) {
            this.status = status;
            return this;
        }

        /**
         * @param retryCount the failed attempts so far — for storage implementations
         * @return this builder
         */
        public Builder retryCount(int retryCount) {
            this.retryCount = retryCount;
            return this;
        }

        /**
         * @param lastError the most recent failure message — for storage implementations
         * @return this builder
         */
        public Builder lastError(String lastError) {
            this.lastError = lastError;
            return this;
        }

        /**
         * @param nextRetryAt the earliest retry time of a FAILED event — for storage
         *                    implementations
         * @return this builder
         */
        public Builder nextRetryAt(Instant nextRetryAt) {
            this.nextRetryAt = nextRetryAt;
            return this;
        }

        /**
         * @return the event; validation happens in {@code OutboxService.publish()}, not here
         */
        public OutboxEvent build() {
            return new OutboxEvent(this);
        }
    }
}
