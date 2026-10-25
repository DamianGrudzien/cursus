package io.github.damiangrudzien.cursus.core.spi;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;

import java.time.Duration;
import java.util.List;

/**
 * SPI for persisting and retrieving {@link OutboxEvent} instances.
 * <p>
 * Implementations must be CDI beans (e.g. {@code @ApplicationScoped}).
 * Provided implementations:
 * <ul>
 *   <li>{@code JdbcOutboxRepository} — for PostgreSQL / MySQL / MariaDB</li>
 *   <li>{@code MongoOutboxRepository} — for MongoDB (replica set)</li>
 * </ul>
 * You can also provide your own implementation: a CDI bean implementing this interface,
 * annotated {@code @Alternative @Priority(1)} so it replaces the built-in one.
 * <p>
 * All methods except {@link #save(OutboxEvent)} are called exclusively by
 * {@code OutboxProcessor}'s scheduled polling and cleanup jobs, via the short-transaction collaborator
 * {@code OutboxProcessingTransactions}: {@link #findPendingEvents}/{@link #findFailedEvents} run
 * in one transaction (the claim), a cycle's PUBLISHED outcomes are persisted together via
 * {@link #updateAll} in one transaction (falling back to one {@link #update} transaction per event
 * if that fails, so one event's persistence failure can't hold back another's), FAILED/DEAD
 * outcomes are each persisted via {@link #update} in their own transaction, and each
 * {@code deleteXOlderThan} call is one batch of the cleanup job, also in its own transaction —
 * see {@code OutboxProcessor}'s class Javadoc for why the whole cycle deliberately isn't one
 * shared transaction anymore. Implementations are free to use whatever locking strategy fits
 * their storage engine, but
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
     * after a crash). Called once per polling cycle by {@code OutboxProcessor}, in the cycle's short
     * claim transaction (together with {@link #findFailedEvents}), which commits before the events
     * are published; their outcomes are persisted later, in separate transactions.
     *
     * @param batchSize maximum number of events to return; implementations should treat
     *                  {@code batchSize <= 0} as "claim nothing" rather than throwing
     * @return claimed pending events, never containing two events with the same
     *         {@code aggregateId}; empty if none are eligible. Which event of an aggregate is its
     *         "earliest" must follow the aggregate's insertion order, not the application-supplied
     *         {@code createdAt} (the built-in JDBC repository uses a database-assigned sequence)
     * @throws OutboxPersistenceException if the claim could not be performed
     */
    List<OutboxEvent> findPendingEvents(int batchSize);

    /**
     * Same as {@link #findPendingEvents(int)}, but may return up to {@code maxEventsPerAggregate}
     * events of the same {@code aggregateId} (see {@code quarkus.cursus.ordering.max-events-per-aggregate}).
     * <p>
     * The events returned for one aggregate must be a contiguous, in-order prefix of that
     * aggregate's {@code PENDING} events (no gaps — skipping one would let a later event be
     * delivered before it), and must all be claimed by this one call, so that no other instance
     * can claim any of them or any later event of that aggregate until each of them is persisted
     * or its lease expires. {@code OutboxProcessor} publishes them sequentially in the returned
     * order and may release the unpublished remainder back to {@code PENDING} via
     * {@link #updateAll}/{@link #update(OutboxEvent)}.
     * <p>
     * The default implementation ignores {@code maxEventsPerAggregate} and delegates to
     * {@link #findPendingEvents(int)} — always correct, just without the throughput benefit.
     *
     * @param batchSize             maximum number of events to return in total
     * @param maxEventsPerAggregate maximum number of events of one aggregate to return
     * @return claimed pending events; within one aggregate in its insertion (delivery) order,
     *         which {@code OutboxProcessor} relies on to publish the chain in that order; empty
     *         if none are eligible
     * @throws OutboxPersistenceException if the claim could not be performed
     */
    default List<OutboxEvent> findPendingEvents(int batchSize, int maxEventsPerAggregate) {
        return findPendingEvents(batchSize);
    }

    /**
     * Claims and returns a batch of {@code FAILED} events eligible for a retry attempt.
     * <p>
     * Only called when {@code quarkus.cursus.retry.enabled=true}, after
     * {@link #findPendingEvents(int)} in the same polling cycle, to fill the remainder of the
     * batch. Claiming semantics are identical to {@link #findPendingEvents(int)}. Implementations
     * should also honor {@link OutboxEvent#getNextRetryAt()} — i.e. only return events whose
     * backoff delay (set by {@link OutboxEvent#markFailed(String, java.time.Duration)}) has
     * already elapsed.
     *
     * @param batchSize     maximum number of events to return
     * @param maxRetryCount events with {@code retryCount >= maxRetryCount} are excluded — those
     *                      are handled by {@code OutboxProcessor} transitioning them to
     *                      {@code DEAD} instead, not by being returned here
     * @return claimed failed events, never containing two events with the same
     *         {@code aggregateId}; empty if none are eligible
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
     * Persists the outcomes of several previously-claimed events at once, with the same per-event
     * semantics as {@link #update(OutboxEvent)} (including the lease-ownership no-op).
     * <p>
     * {@code OutboxProcessor} calls this inside one transaction for every event of a polling
     * cycle that ended {@code PUBLISHED} — the common, high-volume path — so a cycle costs one
     * commit instead of one per event. If this call (or its transaction's commit) fails, the
     * processor falls back to persisting each event individually via {@link #update(OutboxEvent)}
     * in its own transaction, so one bad row still can't prevent the others from being recorded.
     * The default implementation simply delegates to {@link #update(OutboxEvent)} for each event;
     * implementations can override it to use a real batch statement (e.g. JDBC
     * {@code executeBatch()}).
     *
     * @param events the events with their post-attempt state already computed
     * @throws OutboxPersistenceException if the update could not be performed
     */
    default void updateAll(List<OutboxEvent> events) {
        for (OutboxEvent event : events) {
            update(event);
        }
    }

    /**
     * Deletes up to {@code batchSize} events with {@code PUBLISHED} status older than the given
     * retention period, and returns how many were actually deleted.
     * <p>
     * Age is measured from {@code publishedAt}. Called repeatedly, once per batch, by the cleanup
     * cron job ({@code quarkus.cursus.cleanup.cron}) whenever {@code quarkus.cursus.cleanup.enabled=true} —
     * {@code OutboxProcessor} keeps calling this in a loop until a call returns fewer than
     * {@code batchSize} deletions, each call in its own short transaction. Implementations must
     * honor {@code batchSize} (e.g. via {@code LIMIT}) rather than deleting every eligible row in
     * one statement — an unbounded single-statement delete over a large backlog can hold locks
     * and generate replication/WAL volume for far longer than a single batch would.
     *
     * @param olderThan retention period: rows whose {@code publishedAt} is before
     *                  {@code now - olderThan} are eligible ({@code quarkus.cursus.cleanup.retention})
     * @param batchSize maximum number of rows to delete in this call
     * @return number of rows actually deleted in this call (less than {@code batchSize} means no
     *         more eligible rows remain)
     * @throws OutboxPersistenceException if the deletion could not be performed
     */
    int deletePublishedOlderThan(Duration olderThan, int batchSize);

    /**
     * Deletes up to {@code batchSize} events with {@code DEAD} status older than the given
     * retention period, and returns how many were actually deleted. Same batching contract as
     * {@link #deletePublishedOlderThan(Duration, int)}.
     * <p>
     * Age is measured from {@code createdAt} — a DEAD event was never delivered, so it has
     * no {@code publishedAt} to key off. Called by the cleanup scheduler only when
     * {@code quarkus.cursus.cleanup.dead-enabled=true}. Deleting DEAD events discards data that was
     * never delivered to the broker; only enable this once dead events are otherwise captured
     * (e.g. via {@code OutboxDeadEvent}).
     *
     * @param olderThan retention period: rows whose {@code createdAt} is before
     *                  {@code now - olderThan} are eligible
     *                  ({@code quarkus.cursus.cleanup.dead-retention})
     * @param batchSize maximum number of rows to delete in this call
     * @return number of rows actually deleted in this call (less than {@code batchSize} means no
     *         more eligible rows remain)
     * @throws OutboxPersistenceException if the deletion could not be performed
     */
    int deleteDeadOlderThan(Duration olderThan, int batchSize);
}
