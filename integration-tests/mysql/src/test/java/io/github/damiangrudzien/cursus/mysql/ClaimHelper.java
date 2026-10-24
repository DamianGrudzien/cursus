package io.github.damiangrudzien.cursus.mysql;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.jdbc.JdbcOutboxRepository;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;

import java.util.List;

/** Claims through a real JTA transaction, the way OutboxProcessingTransactions.claimBatch() does. */
@ApplicationScoped
public class ClaimHelper {

    @Inject
    JdbcOutboxRepository repository;

    @Transactional
    public List<OutboxEvent> claimPending(int batch) {
        return repository.findPendingEvents(batch);
    }

    @Transactional
    public List<OutboxEvent> claimChains(int batch, int maxEventsPerAggregate) {
        return repository.findPendingEvents(batch, maxEventsPerAggregate);
    }

    @Transactional
    public List<OutboxEvent> claimFailed(int batch, int maxRetryCount) {
        return repository.findFailedEvents(batch, maxRetryCount);
    }
}
