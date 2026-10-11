package io.github.damiangrudzien.outbox.core.service;

import io.github.damiangrudzien.outbox.core.config.OutboxConfig;
import io.github.damiangrudzien.outbox.core.model.OutboxEvent;
import io.github.damiangrudzien.outbox.core.monitoring.OutboxMetrics;
import io.github.damiangrudzien.outbox.core.spi.OutboxRepository;
import io.github.damiangrudzien.outbox.core.spi.StaleLockRecoverable;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;

/**
 * The short, independently-committed JTA transactions {@link OutboxProcessor} uses per polling
 * cycle ({@link #claimBatch()}, {@link #persist}) and per cleanup batch ({@link #deletePublishedBatch},
 * {@link #deleteDeadBatch}). Kept as a separate CDI bean rather than private methods on
 * {@code OutboxProcessor} for a mechanical reason: a
 * normal-scoped bean's {@code @Transactional} interceptor only fires on calls that arrive through
 * its CDI client proxy, and a bean invoking its own methods directly (e.g. a private
 * {@code this.claimBatch()}) bypasses that proxy — the annotation would silently do nothing.
 * Routing these two steps through a collaborator that {@code OutboxProcessor} calls via injection
 * is what makes each one a real, separately-committed transaction instead of accidentally
 * inheriting whatever (if any) transaction the caller happens to be in.
 * <p>
 * Splitting the cycle this way — claim, then publish to the broker with no transaction open at
 * all, then persist each event's outcome in its own transaction — replaces the previous design
 * where the whole cycle (claim + every publish + every update) ran inside one
 * {@code @Transactional(REQUIRED)} method. That design held row locks and a pooled connection for
 * as long as the slowest broker round-trip in the batch took, and a single slow/hanging publish
 * could exceed the JTA transaction timeout — rolling back every already-successful publish in the
 * batch and causing the whole batch to be redelivered on the next cycle. See
 * {@code OutboxProcessor}'s class Javadoc for the full picture.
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
     * Recovers stale locks, then claims and leases a batch of PENDING (and, if
     * {@code quarkus.outbox.retry.enabled}, FAILED) events — all inside one short transaction. The row
     * locks taken by the claim's {@code SELECT ... FOR UPDATE SKIP LOCKED} are held only for the
     * duration of this method, not for the publish step that follows it; see
     * {@code JdbcOutboxRepository.claimEvents()}'s Javadoc for why this still needs a real
     * ambient JTA transaction (not autocommit) to keep those locks held across its own
     * select-then-update pair.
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
     * Persists one event's final status in its own transaction, isolated from every other event
     * in the batch: a failure here rolls back only this event's update, and can never undo
     * another event's already-committed {@code PUBLISHED}/{@code FAILED}/{@code DEAD} status the
     * way sharing one transaction across the whole batch used to.
     */
    @Transactional(Transactional.TxType.REQUIRED)
    void persist(OutboxEvent event) {
        repository.update(event);
    }

    /**
     * Persists several events' final statuses in one transaction — used for every event of a
     * cycle that ended {@code PUBLISHED}, so a cycle pays one commit instead of one per event.
     * All-or-nothing: if this throws, none of {@code events} is persisted, and
     * {@link OutboxProcessor} falls back to {@link #persist} per event to keep one bad row from
     * holding back the rest.
     */
    @Transactional(Transactional.TxType.REQUIRED)
    void persistAll(List<OutboxEvent> events) {
        repository.updateAll(events);
    }

    /**
     * Deletes one batch of old PUBLISHED events in its own transaction. Called repeatedly by
     * {@link OutboxProcessor#cleanupOldEvents()} until a call returns fewer than {@code batchSize}
     * — each batch committing separately is what keeps a large backlog from being deleted (and
     * its locks held) in one unbounded statement.
     */
    @Transactional(Transactional.TxType.REQUIRED)
    int deletePublishedBatch(Duration retention, int batchSize) {
        return repository.deletePublishedOlderThan(retention, batchSize);
    }

    /** Same as {@link #deletePublishedBatch}, but for old DEAD events. */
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
