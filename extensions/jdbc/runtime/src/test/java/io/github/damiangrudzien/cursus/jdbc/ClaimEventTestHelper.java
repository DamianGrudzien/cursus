package io.github.damiangrudzien.cursus.jdbc;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;

import java.util.List;

@ApplicationScoped
public class ClaimEventTestHelper {

    @Inject
    JdbcOutboxRepository jdbcOutboxRepository;

    @Transactional
    public List<String> getIdsInBatch(int batch) {
        return jdbcOutboxRepository.findPendingEvents(batch).stream().map(OutboxEvent::getId).toList();
    }

    @Transactional
    public List<String> getFailedIdsInBatch(int batch, int maxRetryCount) {
        return jdbcOutboxRepository.findFailedEvents(batch, maxRetryCount).stream().map(OutboxEvent::getId).toList();
    }

    /** Like {@link #getFailedIdsInBatch}, but returning the full claimed events, not just ids. */
    @Transactional
    public List<OutboxEvent> getFailedEventsInBatch(int batch, int maxRetryCount) {
        return jdbcOutboxRepository.findFailedEvents(batch, maxRetryCount);
    }

    /**
     * Like {@link #getIdsInBatch}, but against a caller-supplied repository instance instead of
     * the CDI-managed singleton — lets a test construct a second {@code JdbcOutboxRepository}
     * (with its own, different {@code instanceId}) to simulate two application instances racing
     * on the same lease, while still claiming through a real ambient JTA transaction the way
     * {@code JdbcOutboxRepository.claimEvents()} requires (see its Javadoc).
     */
    @Transactional
    public OutboxEvent claimOnePending(JdbcOutboxRepository repository) {
        List<OutboxEvent> claimed = repository.findPendingEvents(1);
        return claimed.isEmpty() ? null : claimed.get(0);
    }

    /** Chain claim ({@code findPendingEvents(batch, maxEventsPerAggregate)}) in a real JTA transaction. */
    @Transactional
    public List<OutboxEvent> claimChains(int batch, int maxEventsPerAggregate) {
        return jdbcOutboxRepository.findPendingEvents(batch, maxEventsPerAggregate);
    }

    /** Same as {@link #claimOnePending}, but claiming a whole batch instead of a single row. */
    @Transactional
    public List<OutboxEvent> claimPendingBatch(JdbcOutboxRepository repository, int batch) {
        return repository.findPendingEvents(batch);
    }
}
