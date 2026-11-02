package io.github.damiangrudzien.cursus.core.internal;

import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.spi.OutboxRepository;
import io.github.damiangrudzien.cursus.core.spi.StaleLockRecoverable;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * The short transactions {@link OutboxProcessor} runs. A separate bean because
 * {@code @Transactional} only applies to calls through the CDI client proxy: on the processor's
 * own methods, it would silently do nothing.
 */
@ApplicationScoped
public class OutboxProcessingTransactions {

    private final OutboxRepository repository;
    private final OutboxConfig config;
    private final OutboxMetrics metrics;
    private final Instance<StaleLockRecoverable> staleLockRecoverable;

    @Inject
    public OutboxProcessingTransactions(OutboxRepository repository,
                                        OutboxConfig config,
                                        OutboxMetrics metrics,
                                        Instance<StaleLockRecoverable> staleLockRecoverable) {
        this.repository = repository;
        this.config = config;
        this.metrics = metrics;
        this.staleLockRecoverable = staleLockRecoverable;
    }

    /**
     * Recovers expired leases, then claims a batch. The claim's row locks last only for this
     * transaction, not for the publish step that follows.
     */
    @Transactional(Transactional.TxType.REQUIRED)
    List<OutboxEvent> claimBatch() {
        recoverStaleLocks();

        int batchSize = config.polling().batchSize();
        int maxEventsPerAggregate = config.ordering().maxEventsPerAggregate();
        List<OutboxEvent> events = new ArrayList<>(maxEventsPerAggregate > 1
                ? repository.findPendingEvents(batchSize, maxEventsPerAggregate)
                : repository.findPendingEvents(batchSize));

        if (config.retry().enabled()) {
            int remaining = batchSize - events.size();
            if (remaining > 0) {
                events.addAll(repository.findFailedEvents(remaining, config.retry().maxAttempts()));
            }
        }
        return events;
    }

    /**
     * Persists one event's outcome, so that a failure rolls back only this event.
     */
    @Transactional(Transactional.TxType.REQUIRED)
    void persist(OutboxEvent event) {
        repository.update(event);
    }

    /**
     * Persists several outcomes in one commit. All or nothing: if it throws,
     * {@link OutboxProcessor} falls back to {@link #persist} per event.
     */
    @Transactional(Transactional.TxType.REQUIRED)
    void persistAll(List<OutboxEvent> events) {
        repository.updateAll(events);
    }

    /** Deletes one batch of old PUBLISHED events. */
    @Transactional(Transactional.TxType.REQUIRED)
    int deletePublishedBatch(Duration retention, int batchSize) {
        return repository.deletePublishedOlderThan(retention, batchSize);
    }

    /** Deletes one batch of old DEAD events. */
    @Transactional(Transactional.TxType.REQUIRED)
    int deleteDeadBatch(Duration deadRetention, int batchSize) {
        return repository.deleteDeadOlderThan(deadRetention, batchSize);
    }

    private void recoverStaleLocks() {
        if (staleLockRecoverable.isUnsatisfied()) return;

        long recovered = staleLockRecoverable.get().recoverStaleLocks();
        if (recovered > 0) {
            metrics.recordRecovered(recovered);
        }
    }
}
