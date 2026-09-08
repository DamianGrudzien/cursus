package io.github.damiangrudzien.outbox.core.spi;

import io.github.damiangrudzien.outbox.core.model.OutboxEvent;

import java.util.List;

/**
 * SPI for persisting and retrieving {@link OutboxEvent} instances.
 * <p>
 * Implementations must be CDI beans (e.g. {@code @ApplicationScoped}).
 * Provided implementations:
 * <ul>
 *   <li>{@code JdbcOutboxRepository} — for PostgreSQL / MySQL / MariaDB</li>
 * </ul>
 * You can also provide your own implementation by creating a CDI bean
 * that implements this interface. Mark the built-in one as {@code @Alternative}
 * or use {@code @Priority} to override it.
 * <p>
 * All methods except {@link #save(OutboxEvent)} are called exclusively by
 * {@code OutboxProcessor}'s two {@code @Scheduled} jobs, each wrapped in its own
 * {@code @Transactional(REQUIRED)} method — {@code findPendingEvents}/{@code findFailedEvents}/
 * {@code update} share the polling job's transaction (one claim-and-publish cycle),
 * while the two {@code deleteXOlderThan} methods share the cleanup job's transaction.
 * Implementations are free to use whatever locking strategy fits their storage engine, but
 * must guarantee that two events with the same {@code aggregateId} are never claimable at
 * the same time across concurrent instances/threads — this is what lets
 * {@code OutboxProcessor} preserve per-aggregate delivery order (see
 * {@code JdbcOutboxRepository}'s {@code SELECT ... FOR UPDATE SKIP LOCKED} plus
 * earliest-per-aggregate predicates for the reference implementation). Any unrecoverable
 * storage failure should be surfaced as {@link OutboxPersistenceException} so it propagates
 * out of the ambient transaction and triggers a rollback rather than leaving the outbox in
 * an inconsistent state.
 */
public interface OutboxRepository {

    /**
     * Persists a new outbox event, typically with {@link OutboxEvent#getStatus()} still
     * {@code PENDING}.
     * <p>
     * Must be called within an already-active transaction — the built-in caller,
     * {@code OutboxService.publish()}, is {@code @Transactional(MANDATORY)} specifically so
     * this insert commits or rolls back atomically with the caller's business write, which is
     * the entire guarantee the outbox pattern exists to provide.
     *
     * @param event the event to persist; must have non-blank {@code eventType},
     *              {@code aggregateType}, {@code aggregateId} and {@code payload}
     * @throws OutboxPersistenceException if the event could not be persisted
     */
    void save(OutboxEvent event);

    /**
     * Claims and returns a batch of {@code PENDING} events ready for publishing.
     * <p>
     * "Claims" means the implementation must atomically mark the returned events so that no
     * other concurrent call — on this instance or another — can return the same event again
     * until {@link #update(OutboxEvent)} persists its outcome or its lease/lock expires (e.g.
     * after a crash). Called once per polling cycle by {@code OutboxProcessor}, inside the same
     * transaction as the subsequent {@link #update(OutboxEvent)} calls for the returned events.
     *
     * @param batchSize maximum number of events to return; implementations should treat
     *                  {@code batchSize <= 0} as "claim nothing" rather than throwing
     * @return claimed pending events ordered by {@code createdAt} ascending, never containing
     *         two events with the same {@code aggregateId}; empty if none are eligible
     * @throws OutboxPersistenceException if the claim could not be performed
     */
    List<OutboxEvent> findPendingEvents(int batchSize);

    /**
     * Claims and returns a batch of {@code FAILED} events eligible for a retry attempt.
     * <p>
     * Only called when {@code outbox.retry.enabled=true}, after
     * {@link #findPendingEvents(int)} in the same polling cycle, to fill the remainder of the
     * batch. Claiming semantics are identical to {@link #findPendingEvents(int)}. Implementations
     * should also honor {@link OutboxEvent#getNextRetryAt()} — i.e. only return events whose
     * backoff delay (computed by {@link OutboxEvent#markFailed(String, java.time.Duration)}) has
     * already elapsed.
     *
     * @param batchSize     maximum number of events to return
     * @param maxRetryCount events with {@code retryCount >= maxRetryCount} are excluded — those
     *                      are handled by {@code OutboxProcessor} transitioning them to
     *                      {@code DEAD} instead, not by being returned here
     * @return claimed failed events ordered by {@code createdAt} ascending, never containing
     *         two events with the same {@code aggregateId}; empty if none are eligible
     * @throws OutboxPersistenceException if the claim could not be performed
     */
    List<OutboxEvent> findFailedEvents(int batchSize, int maxRetryCount);

    /**
     * Persists the outcome of a publish attempt for a previously-claimed event.
     * <p>
     * {@code event} arrives with its state already transitioned by one of
     * {@link OutboxEvent#markPublished()}, {@link OutboxEvent#markFailed(String, java.time.Duration)}
     * or {@link OutboxEvent#markDead()} — this method only persists that state, it must not
     * recompute or second-guess the transition. Because the claiming lease can expire and be
     * recovered (crash recovery) while a publish is still in flight, implementations should
     * treat a call for an event whose lease has since been reclaimed by another instance as a
     * safe no-op rather than overwriting that other instance's result.
     *
     * @param event the event with its post-attempt state already computed
     * @throws OutboxPersistenceException if the update could not be performed
     */
    void update(OutboxEvent event);

    /**
     * Deletes all events with {@code PUBLISHED} status older than the given number of days.
     * <p>
     * Age is measured from {@code publishedAt}. Called once per run of the cleanup cron job
     * ({@code outbox.cleanup.cron}) whenever {@code outbox.cleanup.enabled=true}.
     *
     * @param olderThanDays retention period in days
     * @return number of deleted records
     * @throws OutboxPersistenceException if the deletion could not be performed
     */
    int deletePublishedOlderThan(int olderThanDays);

    /**
     * Deletes all events with {@code DEAD} status older than the given number of days.
     * <p>
     * Age is measured from {@code createdAt} — a DEAD event was never delivered, so it has
     * no {@code publishedAt} to key off. Called by the cleanup scheduler only when
     * {@code outbox.cleanup.dead-enabled=true}. Deleting DEAD events discards data that was
     * never delivered to the broker; only enable this once dead events are otherwise captured
     * (e.g. via {@code OutboxDeadEvent}).
     *
     * @param olderThanDays retention period in days
     * @return number of deleted records
     * @throws OutboxPersistenceException if the deletion could not be performed
     */
    int deleteDeadOlderThan(int olderThanDays);
}
