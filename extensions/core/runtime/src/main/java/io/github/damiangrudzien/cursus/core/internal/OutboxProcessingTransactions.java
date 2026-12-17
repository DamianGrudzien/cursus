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
     * Recovers expired leases, then claims a batch: due FAILED events up to half of it, PENDING
     * events up to the batch size, and FAILED ones again for whatever room is left. Neither kind
     * can starve the other: a steady PENDING load would otherwise fill every batch while each
     * FAILED event blocks its aggregate, and a mass of retries after an outage would hold back
     * every new event. The claim's row locks last only for this transaction, not for the publish
     * step that follows.
     */
    @Transactional(Transactional.TxType.REQUIRED)
    Claim claimBatch() {
        recoverStaleLocks();

        int batchSize = config.polling().batchSize();
        int failedShare = Math.max(1, batchSize / 2);
        Claim claim = new Claim(new ArrayList<>(batchSize), new ArrayList<>());
        int failed = claimFailed(failedShare, claim);

        int remaining = batchSize - failed;
        if (remaining > 0) {
            int maxEventsPerAggregate = config.ordering().maxEventsPerAggregate();
            claim.toPublish().addAll(maxEventsPerAggregate > 1
                    ? repository.findPendingEvents(remaining, maxEventsPerAggregate)
                    : repository.findPendingEvents(remaining));
        }

        remaining = batchSize - claim.size();
        if (failed == failedShare && remaining > 0) {
            claimFailed(remaining, claim);
        }
        return claim;
    }

    /**
     * Claims up to {@code limit} due FAILED events, also those out of attempts under the current
     * configuration (max-attempts lowered, retries switched off): left out, they would stay
     * FAILED forever.
     *
     * @return the number claimed
     */
    private int claimFailed(int limit, Claim claim) {
        List<OutboxEvent> failed = repository.findFailedEvents(limit, Integer.MAX_VALUE);
        for (OutboxEvent event : failed) {
            boolean outOfAttempts = !config.retry().enabled()
                    || event.getRetryCount() >= config.retry().maxAttempts();
            (outOfAttempts ? claim.exhausted() : claim.toPublish()).add(event);
        }
        return failed.size();
    }

    /**
     * One cycle's claimed events: those to publish, and FAILED ones out of attempts, to be
     * reported DEAD without another attempt.
     */
    record Claim(List<OutboxEvent> toPublish, List<OutboxEvent> exhausted) {
        int size() {
            return toPublish.size() + exhausted.size();
        }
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
