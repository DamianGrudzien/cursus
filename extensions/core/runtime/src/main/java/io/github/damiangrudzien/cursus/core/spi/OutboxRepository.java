package io.github.damiangrudzien.cursus.core.spi;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;

import java.time.Duration;
import java.util.List;

/**
 * SPI for persisting and claiming {@link OutboxEvent}s.
 * <p>
 * Implementations are CDI beans. The built-in ones are {@code JdbcOutboxRepository} (PostgreSQL,
 * MySQL, MariaDB) and {@code MongoOutboxRepository} (MongoDB replica set); to replace one, annotate
 * yours {@code @Alternative @Priority(1)}.
 * <p>
 * Two events of one {@code aggregateId} must never be claimable at the same time, across all
 * instances and threads: per-aggregate delivery order relies on it. Storage failures surface as
 * {@link OutboxPersistenceException}, so that the surrounding transaction rolls back.
 */
public interface OutboxRepository {

    /**
     * Persists a new event in the caller's active transaction, so that it commits or rolls back
     * with the business write.
     *
     * @param event the event to persist; {@code eventType}, {@code aggregateType},
     *              {@code aggregateId} and {@code payload} are not blank
     */
    void save(OutboxEvent event);

    /**
     * Claims a batch of {@code PENDING} events: no other call, on any instance, may return them
     * until {@link #update(OutboxEvent)} persists their outcome or their lease expires.
     *
     * @param batchSize maximum number of events; {@code batchSize <= 0} claims nothing
     * @return the claimed events, at most one per {@code aggregateId}: its earliest by insertion
     *         order, not by {@code createdAt}. Empty if none are eligible
     */
    List<OutboxEvent> findPendingEvents(int batchSize);

    /**
     * Same as {@link #findPendingEvents(int)}, but may return up to {@code maxEventsPerAggregate}
     * events of one aggregate.
     * <p>
     * Those events must be a contiguous prefix of the aggregate's {@code PENDING} events, since a
     * gap would let a later event overtake the skipped one, and no other instance may claim them
     * or any later event of the aggregate until they are persisted or their lease expires. The
     * default implementation ignores {@code maxEventsPerAggregate}, which is always correct.
     *
     * @param batchSize             maximum number of events in total
     * @param maxEventsPerAggregate maximum number of events of one aggregate
     * @return the claimed events, within one aggregate in insertion order; empty if none are
     *         eligible
     */
    default List<OutboxEvent> findPendingEvents(int batchSize, int maxEventsPerAggregate) {
        return findPendingEvents(batchSize);
    }

    /**
     * Claims a batch of {@code FAILED} events due for a retry, i.e. whose
     * {@link OutboxEvent#getNextRetryAt()} has passed, with the same semantics as
     * {@link #findPendingEvents(int)}.
     *
     * @param batchSize     maximum number of events
     * @param maxRetryCount events with {@code retryCount >= maxRetryCount} are left out
     * @return the claimed events, at most one per {@code aggregateId}; empty if none are eligible
     */
    List<OutboxEvent> findFailedEvents(int batchSize, int maxRetryCount);

    /**
     * Persists the outcome of a claimed event, whose state {@link OutboxEvent} has already computed.
     * <p>
     * A lease can expire while a publish is in flight: if another instance has reclaimed the
     * event since, this call must be a no-op rather than overwrite that instance's result.
     *
     * @param event the event in its new state
     */
    void update(OutboxEvent event);

    /**
     * Persists the outcomes of several claimed events, with the semantics of
     * {@link #update(OutboxEvent)}. Override it to use a real batch statement.
     *
     * @param events the events in their new state
     */
    default void updateAll(List<OutboxEvent> events) {
        for (OutboxEvent event : events) {
            update(event);
        }
    }

    /**
     * Deletes up to {@code batchSize} {@code PUBLISHED} events older than the retention period.
     * The cleanup job repeats this, each call in its own transaction, so it must honor
     * {@code batchSize} rather than delete every eligible row at once.
     *
     * @param olderThan retention period, measured from {@code publishedAt}
     * @param batchSize maximum number of events to delete
     * @return number of events deleted; less than {@code batchSize} means none are left
     */
    int deletePublishedOlderThan(Duration olderThan, int batchSize);

    /**
     * Deletes up to {@code batchSize} {@code DEAD} events older than the retention period, with the
     * batching of {@link #deletePublishedOlderThan(Duration, int)}.
     *
     * @param olderThan retention period, measured from {@code createdAt}: a {@code DEAD} event has
     *                  no {@code publishedAt}
     * @param batchSize maximum number of events to delete
     * @return number of events deleted; less than {@code batchSize} means none are left
     */
    int deleteDeadOlderThan(Duration olderThan, int batchSize);
}
