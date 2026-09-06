package io.github.quarkusoutbox.core.spi;

import io.github.quarkusoutbox.core.model.OutboxEvent;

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
 */
public interface OutboxRepository {

    /**
     * Persists a new outbox event.
     * Must be called within an active transaction.
     *
     * @param event the event to persist
     */
    void save(OutboxEvent event);

    /**
     * Loads a batch of PENDING events ready for publishing.
     *
     * @param batchSize maximum number of events to return
     * @return list of pending events ordered by {@code createdAt} ascending
     */
    List<OutboxEvent> findPendingEvents(int batchSize);

    /**
     * Loads a batch of FAILED events eligible for retry.
     *
     * @param batchSize     maximum number of events to return
     * @param maxRetryCount events with retryCount >= maxRetryCount are excluded
     * @return list of failed events ordered by {@code createdAt} ascending
     */
    List<OutboxEvent> findFailedEvents(int batchSize, int maxRetryCount);

    /**
     * Updates the event after a publish attempt (status, retryCount, etc.).
     *
     * @param event the event with updated state
     */
    void update(OutboxEvent event);

    /**
     * Deletes all events with PUBLISHED status older than the given number of days.
     * Called by the cleanup scheduler.
     *
     * @param olderThanDays retention period in days
     * @return number of deleted records
     */
    int deletePublishedOlderThan(int olderThanDays);

    /**
     * Deletes all events with DEAD status older than the given number of days.
     * <p>
     * Age is measured from {@code createdAt} — a DEAD event was never delivered, so it has
     * no {@code publishedAt} to key off. Called by the cleanup scheduler only when
     * {@code outbox.cleanup.dead-enabled=true}.
     *
     * @param olderThanDays retention period in days
     * @return number of deleted records
     */
    int deleteDeadOlderThan(int olderThanDays);
}
