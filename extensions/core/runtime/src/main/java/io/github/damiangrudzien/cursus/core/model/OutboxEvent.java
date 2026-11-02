package io.github.damiangrudzien.cursus.core.model;

import java.time.Duration;
import java.time.Instant;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.UUID;

/**
 * A single event in the outbox.
 * <p>
 * Build one with {@link #builder()}: an application sets {@code eventType}, {@code aggregateType},
 * {@code aggregateId}, {@code payload} and optionally {@code id}, {@code headers} and
 * {@code createdAt}. Everything else belongs to the library.
 * <p>
 * This class is the sole authority for state transitions: {@code OutboxRepository} implementations
 * only persist the state computed here. The transition methods are not for application code.
 * See {@link OutboxEventStatus} for the lifecycle.
 * <p>
 * Not thread-safe. {@link #toString()} leaves out the payload and header values, so logging an
 * event can't leak them.
 */
public class OutboxEvent {

    // Caps what a failure with a long exception chain adds to the row and to every log of it.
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
     * Doesn't decide an aggregate's order, which is its insertion order, so clock skew between
     * instances can't reorder delivery. It decides which aggregates a claim serves first.
     *
     * @return when the event was created, by the application's clock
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
     * @return the number of failed publish attempts so far
     */
    public int getRetryCount() {
        return retryCount;
    }

    /**
     * @return the message of the most recent publish failure, kept through the {@code DEAD}
     *         transition; {@code null} until the first failure
     */
    public String getLastError() {
        return lastError;
    }

    /**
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
     * Transitions this event to {@code PUBLISHED} and stamps {@link #getPublishedAt()}.
     * Not for application code.
     */
    public void markPublished() {
        this.status = OutboxEventStatus.PUBLISHED;
        this.publishedAt = Instant.now();
    }

    /**
     * Transitions this event to {@code FAILED}: records the error, truncated to
     * {@value #MAX_LAST_ERROR_LENGTH} characters, counts the attempt and sets
     * {@link #getNextRetryAt()}. Whether the event then goes {@code DEAD} is the caller's decision.
     * Not for application code.
     *
     * @param errorMessage description of the failure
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
     * Transitions this event back to {@code PENDING} without touching any other field, for an event
     * that was never handed to the publisher, so no attempt is counted. Not for application code.
     */
    public void resetToPending() {
        this.status = OutboxEventStatus.PENDING;
    }

    /**
     * Transitions this event to {@code DEAD}: it is no longer retried automatically. Keeps the
     * retry count and last error of the final attempt. Not for application code.
     */
    public void markDead() {
        this.status = OutboxEventStatus.DEAD;
    }

    /**
     * A copy of this event with a different payload and every other field unchanged, used to apply
     * an {@code OutboxPayloadTransformer} without touching the event whose status is tracked.
     *
     * @param newPayload the payload of the copy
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
     * Builder for {@link OutboxEvent}. The lifecycle fields ({@code status}, {@code retryCount},
     * {@code lastError}, {@code publishedAt}, {@code nextRetryAt}) are for storage implementations
     * recreating a stored event; {@code OutboxService.publish()} rejects an event that sets them.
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
         * @param eventType the logical event type, e.g. "OrderCreated"; at most 255 characters
         *                  with the JDBC storage
         * @return this builder
         */
        public Builder eventType(String eventType) {
            this.eventType = eventType;
            return this;
        }

        /**
         * @param aggregateType the aggregate type, e.g. "Order"; at most 255 characters with the
         *                      JDBC storage
         * @return this builder
         */
        public Builder aggregateType(String aggregateType) {
            this.aggregateType = aggregateType;
            return this;
        }

        /**
         * @param aggregateId the aggregate id, the unit of delivery order: its events arrive in
         *                    order if the transactions publishing them don't run concurrently. At
         *                    most 255 characters with the JDBC storage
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
         * @param headers headers forwarded to the broker; copied, {@code null} means none. Names
         *                starting with {@code _outbox_} are control headers, which are not
         *                forwarded, and a name a publisher uses itself is dropped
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
