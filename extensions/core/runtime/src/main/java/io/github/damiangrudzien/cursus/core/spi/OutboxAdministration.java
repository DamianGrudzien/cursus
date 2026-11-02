package io.github.damiangrudzien.cursus.core.spi;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.model.OutboxEventStatus;

import java.util.List;

/**
 * Operator view of the outbox: count and browse events by status, and requeue a {@code DEAD} event
 * once the cause of its failure is fixed.
 * <p>
 * Implemented by the built-in repositories, so an application can inject it whichever storage it
 * uses; a custom {@link OutboxRepository} doesn't have to implement it. Nothing here takes part in
 * claiming: browsing locks no row, and a page may be out of date by the time it is returned.
 */
public interface OutboxAdministration {

    /**
     * @param status the status to count
     * @return number of events currently in {@code status}
     * @throws OutboxPersistenceException if the count could not be performed
     */
    long countByStatus(OutboxEventStatus status);

    /**
     * Returns one page of the events in {@code status}: {@code FAILED} events by
     * {@link OutboxEvent#getNextRetryAt()}, soonest first, every other status by
     * {@link OutboxEvent#getCreatedAt()}, oldest first, ties broken by {@link OutboxEvent#getId()}.
     * Payloads are returned as stored, encoded if an {@link OutboxPayloadTransformer} is in use.
     *
     * @param status the status to list
     * @param offset number of events to skip; negative is treated as 0
     * @param limit  maximum number of events to return; at least 1
     * @return the requested page; empty if {@code offset} is past the end
     * @throws IllegalArgumentException if {@code limit} is less than 1
     * @throws OutboxPersistenceException if the query could not be performed
     */
    List<OutboxEvent> findByStatus(OutboxEventStatus status, int offset, int limit);

    /**
     * Resets a {@code DEAD} event to {@code PENDING} for a fresh round of attempts: the retry count,
     * last error, next retry time and any lease are cleared.
     * <p>
     * With {@code quarkus.cursus.ordering.dead-blocks-aggregate=true} the requeued event is still
     * delivered before the later events of its aggregate. With {@code false} those may already be
     * published, and it arrives out of order.
     *
     * @param id the id of the event to requeue
     * @return {@code true} if a {@code DEAD} event with this id was reset, {@code false} for an
     *         unknown id or an event in any other status
     * @throws OutboxPersistenceException if the update could not be performed
     */
    boolean requeueDeadEvent(String id);
}
