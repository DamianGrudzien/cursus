package io.github.damiangrudzien.cursus.core.model;

/**
 * Lifecycle status of an {@link OutboxEvent}: {@code PENDING → PROCESSING → PUBLISHED}, with
 * {@code PROCESSING → FAILED → DEAD} on repeated failure and {@code PROCESSING → PENDING} when a
 * lease expires or an event is released unsent.
 */
public enum OutboxEventStatus {

    /**
     * Stored, waiting to be claimed.
     */
    PENDING,

    /**
     * Claimed under a lease and being published. Goes back to {@code PENDING} when the lease
     * expires, if the claiming instance crashed before recording the outcome.
     */
    PROCESSING,

    /**
     * Acknowledged by the broker. Terminal; removed by the cleanup job after its retention period.
     */
    PUBLISHED,

    /**
     * The last publish attempt failed. Retried once {@link OutboxEvent#getNextRetryAt()} has
     * passed; blocks the later events of its aggregate until it is published.
     */
    FAILED,

    /**
     * Out of attempts. Terminal: never retried automatically, it needs an operator or a dead-letter
     * process, and is reported through a log, a counter and {@code OutboxDeadEvent}.
     */
    DEAD
}
