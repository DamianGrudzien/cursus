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

    /** Against a given repository, to simulate a second instance, in a real JTA transaction. */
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
