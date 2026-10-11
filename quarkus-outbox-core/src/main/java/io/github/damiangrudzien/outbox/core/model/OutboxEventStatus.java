package io.github.damiangrudzien.outbox.core.model;

/**
 * Lifecycle status of an {@link OutboxEvent}.
 * <p>
 * Full lifecycle: {@code PENDING → PROCESSING → PUBLISHED}, with
 * {@code PROCESSING → FAILED → DEAD} on repeated failure, and {@code PROCESSING → PENDING} on
 * lease expiry (crash recovery). {@code OutboxRepository} implementations only ever persist a
 * status already computed by one of {@link OutboxEvent}'s {@code markPublished}/
 * {@code markFailed}/{@code markDead}/{@code resetToPending} methods — they never decide
 * transitions themselves.
 */
public enum OutboxEventStatus {

    /**
     * Initial status set on {@link OutboxEvent} creation ({@code OutboxService.publish()}), and
     * the status a lease-expired event is reset back to by repository-level stale-lock recovery
     * (see {@code StaleLockRecoverable}). Eligible to be claimed by
     * {@code OutboxRepository.findPendingEvents(int)}.
     */
    PENDING,

    /**
     * Set by a repository's claim operation (e.g. {@code JdbcOutboxRepository}'s
     * {@code SELECT ... FOR UPDATE SKIP LOCKED} plus per-row lease {@code UPDATE}) while
     * {@code OutboxProcessor} attempts to publish the event within the current polling cycle's
     * transaction. Reset back to {@code PENDING} if the claiming instance crashes before its
     * lease (see {@code quarkus.outbox.jdbc.lease-duration}) expires and is recovered.
     */
    PROCESSING,

    /**
     * Terminal success status, set by {@link OutboxEvent#markPublished()} once the configured
     * {@code OutboxEventPublisher} has confirmed delivery. {@code publishedAt} is stamped at
     * this point and used by the cleanup job's retention window.
     */
    PUBLISHED,

    /**
     * Set by {@link OutboxEvent#markFailed(String, java.time.Duration)} after an unsuccessful
     * publish attempt. Eligible for another attempt via
     * {@code OutboxRepository.findFailedEvents(int, int)} once {@code quarkus.outbox.retry.enabled=true}
     * and {@link OutboxEvent#getNextRetryAt()} has elapsed; otherwise stays {@code FAILED}
     * indefinitely.
     */
    FAILED,

    /**
     * Terminal failure status, set by {@link OutboxEvent#markDead()} once
     * {@link OutboxEvent#getRetryCount()} reaches {@code quarkus.outbox.retry.max-attempts}. Never
     * retried automatically; fires the DEAD monitoring layers (log, Micrometer counter,
     * {@code OutboxDeadEvent} CDI event) and requires manual intervention or a dead-letter
     * process.
     */
    DEAD
}
