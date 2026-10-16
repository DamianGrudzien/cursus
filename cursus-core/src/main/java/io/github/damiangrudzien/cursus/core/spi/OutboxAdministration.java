package io.github.damiangrudzien.cursus.core.spi;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.model.OutboxEventStatus;

import java.util.List;

/**
 * Operator-facing view of the outbox: count and browse events by status, and requeue a
 * {@code DEAD} event once the cause of its failure is fixed — what an admin endpoint, a support
 * tool or the Dev UI card needs, without hand-written SQL or queries against one specific storage
 * backend.
 * <p>
 * Optional, like {@link StaleLockRecoverable}: implemented by the built-in
 * {@code JdbcOutboxRepository} and {@code MongoOutboxRepository}, so an application injects it
 * directly ({@code @Inject OutboxAdministration administration}) whichever storage module is on
 * the classpath. A custom {@link OutboxRepository} doesn't have to implement it; code that must
 * work without it looks it up through {@code Instance<OutboxAdministration>}.
 * <p>
 * Nothing here takes part in claiming: browsing never locks or leases a row, so it can run while
 * {@code OutboxProcessor} is working, and a page may already be out of date when it is returned.
 */
public interface OutboxAdministration {

    /**
     * Returns the current number of events in {@code status} — a cheap single-status alternative
     * to {@link OutboxStatsProvider#currentBacklogStats()}, e.g. for a health check or for
     * paginating {@link #findByStatus}.
     *
     * @param status the status to count
     * @return number of events currently in {@code status}
     * @throws OutboxPersistenceException if the count could not be performed
     */
    long countByStatus(OutboxEventStatus status);

    /**
     * Returns one page of the events in {@code status}, read-only, in the order an operator works
     * through them: {@code FAILED} events by {@link OutboxEvent#getNextRetryAt()} (soonest retry
     * first), every other status by {@link OutboxEvent#getCreatedAt()} (oldest first), ties
     * broken by {@link OutboxEvent#getId()} so consecutive pages neither skip nor repeat an event
     * while the set itself doesn't change.
     * <p>
     * The events carry their payload as stored — still encoded, if an
     * {@link OutboxPayloadTransformer} is configured.
     *
     * @param status the status to list
     * @param offset number of matching events to skip (0-based); negative is treated as 0
     * @param limit  maximum number of events to return; at least 1
     * @return the requested page; empty if {@code offset} is past the end
     * @throws IllegalArgumentException if {@code limit} is less than 1
     * @throws OutboxPersistenceException if the query could not be performed
     */
    List<OutboxEvent> findByStatus(OutboxEventStatus status, int offset, int limit);

    /**
     * Resets a {@code DEAD} event to {@code PENDING} for a fresh round of publish attempts:
     * {@code retryCount} back to 0, {@code lastError}, {@code nextRetryAt} and any lease cleared.
     * One atomic update of that single event; it joins the caller's transaction where the storage
     * takes part in one (JDBC under JTA).
     * <p>
     * With {@code quarkus.cursus.ordering.dead-blocks-aggregate=true} (the default) the DEAD event
     * has been blocking every later event of its aggregate, so the requeued event is still
     * delivered before them. With {@code false}, later events of the aggregate may already have
     * been published, and requeuing delivers this one out of order.
     *
     * @param id the id of the event to requeue
     * @return {@code true} if a {@code DEAD} event with this id was found and reset; {@code false}
     *         for an unknown id or an event in any other status (e.g. already requeued)
     * @throws OutboxPersistenceException if the update could not be performed
     */
    boolean requeueDeadEvent(String id);
}
