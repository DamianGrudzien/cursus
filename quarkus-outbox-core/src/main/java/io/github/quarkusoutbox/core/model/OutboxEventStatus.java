package io.github.quarkusoutbox.core.model;

/**
 * Lifecycle status of an {@link OutboxEvent}.
 */
public enum OutboxEventStatus {

    /**
     * Event has been persisted and is waiting to be published.
     */
    PENDING,

    /**
     * Event has been claimed by an instance and is being published. Reset back to
     * {@code PENDING} if the claiming instance crashes before its lease expires.
     */
    PROCESSING,

    /**
     * Event has been successfully published to the message broker.
     */
    PUBLISHED,

    /**
     * Publishing failed. The event will be retried up to the configured max retry count.
     */
    FAILED,

    /**
     * Event exceeded the maximum retry count and will not be retried automatically.
     * Requires manual intervention or a dead-letter process.
     */
    DEAD
}
