package io.github.damiangrudzien.cursus.core.internal;

import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.core.internal.tracing.OutboxTracing;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.model.OutboxEventStatus;
import io.github.damiangrudzien.cursus.core.monitoring.OutboxDeadEvent;
import io.github.damiangrudzien.cursus.core.spi.OutboxEventPublisher;
import io.github.damiangrudzien.cursus.core.spi.OutboxPayloadTransformer;
import io.github.damiangrudzien.cursus.core.spi.OutboxPersistenceException;
import io.github.damiangrudzien.cursus.core.spi.OutboxPublishException;
import io.github.damiangrudzien.cursus.core.spi.OutboxRepository;
import io.github.damiangrudzien.cursus.core.spi.OutboxStatsProvider;
import io.github.damiangrudzien.cursus.core.spi.StaleLockRecoverable;
import io.github.damiangrudzien.cursus.core.spi.StaleLockRelease;
import io.quarkus.runtime.Shutdown;
import io.quarkus.scheduler.Scheduled;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Event;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;
import org.jboss.logging.MDC;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.IntSupplier;

/**
 * Storage- and broker-agnostic orchestrator for the outbox pattern: the only place in this
 * library where polling, retry backoff and DEAD-lettering logic live. Everything it does is
 * driven through the two extension points defined in {@code core/spi} — {@link OutboxRepository}
 * for claiming/persisting events and {@link OutboxEventPublisher} for delivering them — so a
 * custom storage or broker module only has to implement those SPIs correctly to plug into this
 * same flow.
 *
 * <h2>Processing flow per cycle ({@link #processOutbox()})</h2>
 * <ol>
 *   <li><b>Claim</b> (one short transaction, {@link OutboxProcessingTransactions#claimBatch()}) —
 *       recover PROCESSING rows with expired leases → PENDING via the optional
 *       {@link StaleLockRecoverable} SPI, then claim PENDING events (up to
 *       {@code quarkus.cursus.polling.batch-size}) and, if {@code quarkus.cursus.retry.enabled},
 *       FAILED events within {@code quarkus.cursus.retry.max-attempts} to fill the rest of the
 *       batch</li>
 *   <li><b>Publish</b> (no transaction, different aggregates concurrently) — each claimed event
 *       is handed to {@link OutboxEventPublisher#publishAsync}, and every future in the batch is
 *       awaited against one shared deadline (see {@link #awaitOutcome}); several claimed events
 *       of one aggregate (a chain) go strictly one after another (see {@link #publishChains})</li>
 *   <li><b>Finalize</b> — every PUBLISHED outcome of the cycle in one short transaction
 *       ({@link OutboxProcessingTransactions#persistAll}, falling back to one transaction per
 *       event if that fails); each failure in its own short transaction
 *       ({@link OutboxProcessingTransactions#persist}) as FAILED, or DEAD once retryCount reaches
 *       {@code quarkus.cursus.retry.max-attempts} (+ log ERROR + Micrometer + CDI event, fired only after
 *       that transaction commits)</li>
 * </ol>
 * One scheduled run repeats this cycle back to back ("drains") while claims keep returning
 * events and cycles keep making progress, bounded by {@code quarkus.cursus.polling.drain-max-duration}
 * — see {@link #processOutbox()} and {@link #shouldDrainAgain}.
 * This job runs on the {@code @Scheduled} interval configured by {@code quarkus.cursus.polling.interval}
 * (default 5s), with {@code concurrentExecution = SKIP} so a slow cycle is never joined by an
 * overlapping one competing for the same connection pool. Claiming and persisting each run in
 * their own short transaction via {@link OutboxProcessingTransactions} — deliberately not one
 * transaction spanning the whole cycle, since that used to hold row locks and a pooled connection
 * for as long as the slowest broker round-trip in the batch took: a single slow/hanging publish
 * could exceed the JTA transaction timeout, rolling back every already-successful publish in the
 * batch and causing the whole batch to be redelivered on the next cycle. A separate
 * {@code @Scheduled} cron job, {@link #cleanupOldEvents()} ({@code quarkus.cursus.cleanup.cron}), deletes
 * old PUBLISHED (and, opt-in, DEAD) rows in batches, each its own transaction. A third
 * {@code @Scheduled} job, {@link #refreshBacklogStats()} ({@code quarkus.cursus.metrics.stats-interval}),
 * refreshes the {@code cursus.backlog.*} gauges. All three jobs no-op entirely while
 * {@code quarkus.cursus.enabled=false}.
 *
 * <h2>Monitoring on DEAD events</h2>
 * Three layers fire simultaneously (see {@link #notifyDead(OutboxEvent)}):
 * <ul>
 *   <li><b>Log ERROR with MDC</b> — structured fields for log aggregation (Loki, ELK)</li>
 *   <li><b>Micrometer counter</b> — {@code cursus.events.dead} for Prometheus alerting</li>
 *   <li><b>CDI Event</b> — {@link OutboxDeadEvent} for custom application-level handlers</li>
 * </ul>
 *
 * <h2>Stale lock handling</h2>
 * Both {@link StaleLockRecoverable} (checked at the start of every polling cycle) and
 * {@link StaleLockRelease} (checked once on {@link #shutdown()}) are optional SPIs, looked up
 * via CDI {@link Instance}: a repository that doesn't use lease-based locking simply doesn't
 * implement them, and the corresponding step becomes a no-op rather than failing.
 */
@ApplicationScoped
public class OutboxProcessor {

    private static final Logger log = Logger.getLogger(OutboxProcessor.class);

    // MDC keys used in structured logs for DEAD events
    private static final String MDC_EVENT_ID = "outbox.eventId";
    private static final String MDC_EVENT_TYPE = "outbox.eventType";
    private static final String MDC_AGGREGATE_TYPE = "outbox.aggregateType";
    private static final String MDC_AGGREGATE_ID = "outbox.aggregateId";
    private static final String MDC_RETRY_COUNT = "outbox.retryCount";
    private static final String MDC_LAST_ERROR = "outbox.lastError";

    private final OutboxEventPublisher publisher;
    private final OutboxConfig config;
    private final OutboxMetrics metrics;
    private final Event<OutboxDeadEvent> deadEventBus;
    private final Instance<StaleLockRelease> staleLockRelease;
    private final Instance<OutboxStatsProvider> statsProvider;
    private final OutboxProcessingTransactions transactions;
    private final Instance<OutboxPayloadTransformer> payloadTransformer;
    private final OutboxTracing tracing;

    // Set first thing in shutdown(): a scheduled run that starts afterwards claims nothing, a drain
    // run in progress stops after its current cycle, and that cycle hands nothing off any more.
    private volatile boolean shuttingDown;

    // Held for the whole of a scheduled run; shutdown() waits for it before releasing this
    // instance's leases (see there).
    private final ReentrantLock runLock = new ReentrantLock();

    @Inject
    public OutboxProcessor(OutboxEventPublisher publisher,
                           OutboxConfig config,
                           OutboxMetrics metrics,
                           Event<OutboxDeadEvent> deadEventBus,
                           Instance<StaleLockRelease> staleLockRelease,
                           Instance<OutboxStatsProvider> statsProvider,
                           OutboxProcessingTransactions transactions,
                           Instance<OutboxPayloadTransformer> payloadTransformer,
                           OutboxTracing tracing) {
        this.publisher = publisher;
        this.config = config;
        this.metrics = metrics;
        this.deadEventBus = deadEventBus;
        this.staleLockRelease = staleLockRelease;
        this.statsProvider = statsProvider;
        this.transactions = transactions;
        this.payloadTransformer = payloadTransformer;
        this.tracing = tracing;
    }

    // For the tests: without tracing.
    OutboxProcessor(OutboxEventPublisher publisher, OutboxConfig config, OutboxMetrics metrics,
                    Event<OutboxDeadEvent> deadEventBus, Instance<StaleLockRelease> staleLockRelease,
                    Instance<OutboxStatsProvider> statsProvider, OutboxProcessingTransactions transactions,
                    Instance<OutboxPayloadTransformer> payloadTransformer) {
        this(publisher, config, metrics, deadEventBus, staleLockRelease, statsProvider, transactions,
                payloadTransformer, OutboxTracing.NOOP);
    }

    // -------------------------------------------------------------------------
    // Scheduled jobs
    // -------------------------------------------------------------------------

    /**
     * Runs one scheduled polling run: one or more back-to-back cycles, each of which claims a
     * batch of PENDING (and, if retry is enabled, FAILED) events, publishes them (different
     * aggregates concurrently), and persists the outcome of every attempt.
     * <p>
     * Invoked by the Quarkus scheduler every {@code quarkus.cursus.polling.interval}; not intended to be
     * called directly. Within a cycle ({@link #runCycle()}), claiming happens in one short
     * transaction ({@link OutboxProcessingTransactions#claimBatch()}); publishing then happens
     * with no transaction open at all, different aggregates concurrently, bounded by one deadline shared
     * across the whole batch (see {@link #awaitOutcome}); the cycle's PUBLISHED outcomes are then
     * persisted together in one short transaction, and each FAILED/DEAD outcome in its own (see
     * {@link #persistOutcomes} and {@link #handlePublishFailure}). With
     * {@code quarkus.cursus.ordering.max-events-per-aggregate > 1} a claim can hold several consecutive
     * events of one aggregate; those are published strictly one after another (see
     * {@link #publishChains}). After a cycle, another one
     * starts immediately as long as the previous one made progress (see {@link #shouldDrainAgain}),
     * within the {@code quarkus.cursus.polling.drain-max-duration} budget — this is what lifts
     * per-aggregate throughput above one claimable prefix of an aggregate per polling interval
     * (one event without chains, up to {@code max-events-per-aggregate} with them). Skipped entirely if
     * {@code quarkus.cursus.enabled=false} — see {@link OutboxDisabledSkipPredicate} — so a
     * disabled outbox produces zero scheduler executions instead of a steady stream of empty ones.
     */
    @Scheduled(every = "${quarkus.cursus.polling.interval:PT5S}", identity = "outbox-processor",
            concurrentExecution = Scheduled.ConcurrentExecution.SKIP,
            skipExecutionIf = OutboxDisabledSkipPredicate.class)
    public void processOutbox() {
        if (shuttingDown) return;
        runLock.lock();
        try {
            if (shuttingDown) return; // shutdown() held the lock until it released the leases
            Instant drainDeadline = Instant.now().plus(config.polling().drainMaxDuration());
            int iterations = 0;
            boolean claimedAnything = false;
            CycleResult result;
            do {
                result = runCycle();
                iterations++;
                claimedAnything |= result.claimed() > 0;
            } while (shouldDrainAgain(result, drainDeadline));

            if (claimedAnything) {
                metrics.recordDrainIterations(iterations);
                if (iterations > 1) {
                    log.debugf("Outbox drain run finished after %s cycle(s).", iterations);
                }
            }
        } finally {
            runLock.unlock();
        }
    }

    /**
     * Whether {@link #processOutbox()} should immediately run another cycle instead of waiting
     * for the next scheduler tick — see {@code OutboxConfig.Polling.drainMaxDuration()} for the
     * rationale behind each condition. In particular, the loop keys off "claimed anything", not
     * "claimed a full batch": hot aggregates contribute one event per claim each, so a backlog
     * concentrated on a few of them never fills a batch. And it keeps going through partial
     * publish failures as long as the cycle published something: a failed event blocks only its
     * own aggregate (FAILED is excluded from the next claims until its backoff elapses), so
     * stopping the whole run for it would hold every healthy aggregate back until the next tick —
     * with 10% failures on a few hot aggregates, that meant tens of seconds of added latency.
     */
    private boolean shouldDrainAgain(CycleResult result, Instant drainDeadline) {
        return result.claimed() > 0
                && result.madeProgress()
                && !shuttingDown
                && !Thread.currentThread().isInterrupted()
                && Instant.now().isBefore(drainDeadline);
    }

    /**
     * Runs one claim-publish-persist cycle and reports how many events it claimed and whether it
     * made progress, i.e. whether draining may continue: at least one event published, its
     * outcomes persisted without falling back to per-event transactions, and the publish budget
     * not exhausted. A cycle where nothing got published (broker down), persistence struggled
     * (database trouble), or sends ran into the deadline (broker too slow) ends the drain loop in
     * {@link #processOutbox()}, leaving the affected events to the regular retry/lease machinery
     * on the next scheduler tick rather than churning through them in a tight loop.
     */
    private CycleResult runCycle() {
        long startNanos = System.nanoTime();
        List<OutboxEvent> events;
        try {
            events = transactions.claimBatch();
        } catch (OutboxPersistenceException e) {
            if (!e.isTransientConflict()) {
                throw e;
            }
            // Lost a race with a concurrent claim (e.g. a deadlock on MySQL/MariaDB): rolled back,
            // nothing claimed - the next cycle simply tries again.
            log.warnf("Outbox claim conflicted with a concurrent transaction and was rolled back; "
                    + "trying again next cycle (%s)", rootMessage(e));
            return CycleResult.EMPTY;
        }

        if (events.isEmpty()) {
            log.trace("No pending outbox events found.");
            return CycleResult.EMPTY;
        }

        log.debugf("Processing %s outbox event(s).", events.size());

        // One deadline shared by the whole cycle, not restarted per event: sends of different
        // aggregates race each other rather than queue up, so an independent per-event timeout
        // on top would let sequential future.get() calls stack into up to batch-size * timeout of
        // worst-case wall-clock wait even though the sends themselves finish concurrently.
        Instant batchDeadline = Instant.now().plus(config.publish().timeout());
        List<OutboxEvent> published = new ArrayList<>(events.size());
        List<OutboxEvent> released = new ArrayList<>();
        publishChains(events, batchDeadline, published, released);
        boolean budgetExhausted = !Instant.now().isBefore(batchDeadline);

        List<OutboxEvent> outcomes = new ArrayList<>(published.size() + released.size());
        outcomes.addAll(published);
        outcomes.addAll(released);
        boolean persistedCleanly = persistOutcomes(outcomes);
        if (!released.isEmpty()) {
            metrics.recordChainReleased(released.size());
        }

        metrics.recordCycle(Duration.ofNanos(System.nanoTime() - startNanos), events.size());
        return new CycleResult(events.size(), !published.isEmpty() && persistedCleanly && !budgetExhausted);
    }

    /**
     * Publishes a claimed batch as one chain per aggregate, in rounds: round {@code r} hands the
     * {@code r}-th event of every still-running chain to the publisher at once, then awaits them
     * all against {@code batchDeadline}. So different aggregates publish concurrently, while a
     * chain's next event is handed off only after the broker acknowledged the previous one — the
     * sequencing that keeps per-aggregate order across topics and across a failed send, which
     * pipelining same-key sends would not (a later record can overtake an expired earlier one in
     * the producer). A repository that claims one event per aggregate (the default) yields chains
     * of one, i.e. a single round with every event in flight at once.
     * <p>
     * When an event fails (or times out) its chain stops there: the event itself goes through
     * {@link #handlePublishFailure} as usual, and every later event of the chain — never handed
     * to the publisher — is reset to {@code PENDING} into {@code released}, without counting a
     * retry. The same happens to all remaining events when the deadline passes or shutdown
     * starts between rounds - and within a round, to every chain not yet handed off: a hand-off
     * can block (Kafka's {@code send()} waits up to {@code max.block.ms} for metadata of a broker
     * it can't reach), and a round that kept handing events off past the deadline could hold its
     * claims for many times the lease, until other instances reclaim them. An event whose outcome
     * is unknown is never released: it's the one that was in flight, and it is failed instead, so
     * it can't be overtaken by its own tail.
     */
    private void publishChains(List<OutboxEvent> events, Instant batchDeadline,
                               List<OutboxEvent> published, List<OutboxEvent> released) {
        List<Chain> running = groupIntoChains(events);

        while (!running.isEmpty()) {
            // IdentityHashMap: keyed by the chain object itself, which has no equals()/hashCode().
            Map<Chain, CompletableFuture<Void>> round = new IdentityHashMap<>();
            List<Chain> handedOff = new ArrayList<>(running.size());
            for (Chain chain : running) {
                if (Instant.now().isBefore(batchDeadline) && !shuttingDown) {
                    round.put(chain, processAsyncEvent(chain.current()));
                    handedOff.add(chain);
                } else {
                    chain.releaseFromCurrent(released);
                }
            }

            List<Chain> next = new ArrayList<>(handedOff.size());
            for (Chain chain : handedOff) {
                if (awaitOutcome(chain.current(), round.get(chain), batchDeadline, published)) {
                    if (chain.advance()) {
                        next.add(chain);
                    }
                } else {
                    chain.releaseAfterCurrent(released);
                }
            }
            running = next;
        }
    }

    // Keeps the claim's order both across chains (first-seen aggregate first) and within each
    // chain — the repository returns each aggregate's events in its insertion order (see
    // OutboxRepository.findPendingEvents(int, int)), which is exactly its delivery order.
    private static List<Chain> groupIntoChains(List<OutboxEvent> events) {
        Map<String, List<OutboxEvent>> byAggregate = new LinkedHashMap<>();
        for (OutboxEvent event : events) {
            byAggregate.computeIfAbsent(event.getAggregateId(), id -> new ArrayList<>()).add(event);
        }
        List<Chain> chains = new ArrayList<>(byAggregate.size());
        byAggregate.values().forEach(chainEvents -> chains.add(new Chain(chainEvents)));
        return chains;
    }

    /** One aggregate's claimed events, in delivery order, with a cursor on the next to publish. */
    private static final class Chain {
        private final List<OutboxEvent> events;
        private int position;

        Chain(List<OutboxEvent> events) {
            this.events = events;
        }

        OutboxEvent current() {
            return events.get(position);
        }

        /** Moves to the next event; {@code false} once the chain is fully published. */
        boolean advance() {
            return ++position < events.size();
        }

        void releaseFromCurrent(List<OutboxEvent> released) {
            release(position, released);
        }

        void releaseAfterCurrent(List<OutboxEvent> released) {
            release(position + 1, released);
        }

        private void release(int from, List<OutboxEvent> released) {
            for (int i = from; i < events.size(); i++) {
                OutboxEvent event = events.get(i);
                event.resetToPending();
                released.add(event);
            }
        }
    }

    /**
     * Awaits the outcome of one event's publish attempt against the batch's shared deadline. On
     * success the event is marked {@code PUBLISHED} in memory and added to {@code published}, to
     * be persisted together with the rest of the cycle's successes by {@link #persistOutcomes};
     * on failure it is marked FAILED/DEAD and persisted right away, in its own transaction, by
     * {@link #handlePublishFailure}.
     * <p>
     * Any {@link RuntimeException} escaping the failure path (e.g. a broken
     * {@code MeterRegistry}, a bug in a custom publisher/repository, or {@code persist} itself
     * failing) is deliberately caught and logged
     * rather than left to propagate: it can only roll back this one event's own short
     * transaction, never another event's status, so there is nothing left here for the exception
     * to protect by propagating further. An {@link Error} is intentionally left to propagate,
     * since a JVM-level failure should still abort in-flight work.
     *
     * @return {@code true} if the publish succeeded, {@code false} on any failure
     */
    private boolean awaitOutcome(OutboxEvent event, CompletableFuture<Void> future, Instant batchDeadline,
                                 List<OutboxEvent> published) {
        try {
            try {
                awaitDeadline(future, batchDeadline);
                event.markPublished();
                published.add(event);
                return true;

            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                handlePublishFailure(event, e);
            } catch (ExecutionException | TimeoutException e) {
                handlePublishFailure(event, e);
            }
        } catch (RuntimeException unexpected) {
            if (unexpected instanceof OutboxPersistenceException persistence && persistence.isTransientConflict()) {
                // Lost a race (e.g. a deadlock on MySQL/MariaDB) and rolled back: the event stays
                // claimed until its lease expires, then it is recovered and retried.
                log.warnf("Could not record the outcome of outbox event %s (conflict with a concurrent "
                        + "transaction, rolled back); it is retried once its lease expires (%s)", event.getId(),
                        rootMessage(persistence));
            } else {
                log.errorf(unexpected, "Unexpected error while finalizing outbox event; skipping it for this "
                                + "cycle: id=%s, type=%s, aggregateId=%s",
                        event.getId(), event.getEventType(), event.getAggregateId());
            }
        }
        return false;
    }

    /**
     * Persists the cycle's PUBLISHED events, together with any chain events released back to
     * PENDING, in one transaction ({@link OutboxProcessingTransactions#persistAll}) — one commit
     * per cycle instead of one per event, which matters once the drain loop makes the cycle's own
     * duration the per-aggregate throughput ceiling. If that shared transaction fails, falls back
     * to one transaction per event ({@link OutboxProcessingTransactions#persist}), so a single bad
     * row still can't keep the rest of the batch from being recorded. An event whose fallback
     * persist also fails simply stays PROCESSING until its lease expires and is then redelivered
     * (a PUBLISHED one) or claimed again (a released one) — a duplicate, never a loss or a
     * reordering: while it stays PROCESSING, the claim queries don't hand out any later event of
     * its aggregate.
     *
     * @return {@code true} if the shared transaction succeeded, {@code false} if the fallback ran
     */
    private boolean persistOutcomes(List<OutboxEvent> outcomes) {
        if (outcomes.isEmpty()) return true;

        try {
            transactions.persistAll(outcomes);
            outcomes.forEach(this::recordPersisted);
            return true;
        } catch (RuntimeException batchFailure) {
            log.warnf(batchFailure, "Persisting %s outbox event outcome(s) in one transaction failed; "
                    + "falling back to one transaction per event.", outcomes.size());
        }

        for (OutboxEvent event : outcomes) {
            try {
                transactions.persist(event);
                recordPersisted(event);
            } catch (RuntimeException unexpected) {
                log.errorf(unexpected, "Failed to persist %s status of outbox event; it stays PROCESSING "
                                + "until its lease expires: id=%s, type=%s, aggregateId=%s",
                        event.getStatus(), event.getId(), event.getEventType(), event.getAggregateId());
            }
        }
        return false;
    }

    private void recordPersisted(OutboxEvent event) {
        if (event.getStatus() == OutboxEventStatus.PUBLISHED) {
            recordPublished(event);
        }
    }

    private void recordPublished(OutboxEvent event) {
        metrics.recordPublished(event.getEventType(), event.getAggregateType());
        metrics.recordPublishLatency(event.getEventType(), event.getAggregateType(),
                Duration.between(event.getCreatedAt(), Instant.now()));
        log.debugf("Outbox event published: id=%s, type=%s, aggregateId=%s",
                event.getId(), event.getEventType(), event.getAggregateId());
    }

    // The database's own message for a wrapped driver exception, for one-line WARNs.
    private static String rootMessage(OutboxPersistenceException e) {
        return e.getCause() != null ? e.getCause().getMessage() : e.getMessage();
    }

    /** Outcome of one {@link #runCycle()}: events claimed, and whether draining may continue. */
    private record CycleResult(int claimed, boolean madeProgress) {
        static final CycleResult EMPTY = new CycleResult(0, false);
    }

    /**
     * Waits for {@code future} to complete, but never past {@code batchDeadline} — unlike
     * {@code future.get(timeout, unit)} called fresh per event, the remaining budget shrinks as
     * later events in the batch are awaited, instead of every event getting its own full timeout.
     * An outcome that is already known is taken as it is, even past the deadline: the deadline
     * bounds waiting, and a send acknowledged while an earlier event of the round used up the
     * budget (or, with a publisher that only implements the synchronous {@code publish}, before
     * this round's awaiting even started) must not be failed and sent again.
     */
    private void awaitDeadline(CompletableFuture<Void> future, Instant batchDeadline)
            throws InterruptedException, ExecutionException, TimeoutException {
        if (future.isDone()) {
            future.get();
            return;
        }
        long remainingMillis = Duration.between(Instant.now(), batchDeadline).toMillis();
        try {
            if (remainingMillis <= 0) {
                throw new TimeoutException();
            }
            future.get(remainingMillis, TimeUnit.MILLISECONDS);
        } catch (TimeoutException e) {
            // The JDK's TimeoutException has no message, and this one becomes the event's lastError.
            throw new TimeoutException("No broker acknowledgement within the cycle's publish budget "
                    + "(quarkus.cursus.publish.timeout=" + config.publish().timeout() + ")");
        }
    }

    /**
     * Deletes PUBLISHED events older than {@code quarkus.cursus.cleanup.retention}, and, only when
     * {@code quarkus.cursus.cleanup.dead-enabled} is set, DEAD events older than
     * {@code quarkus.cursus.cleanup.dead-retention}.
     * <p>
     * Invoked by the Quarkus scheduler on the {@code quarkus.cursus.cleanup.cron} schedule; not
     * intended to be called directly. Skipped entirely if {@code quarkus.cursus.enabled=false} (see
     * {@link OutboxDisabledSkipPredicate}); a no-op if {@code quarkus.cursus.cleanup.enabled=false}.
     * DEAD cleanup stays opt-in because a DEAD event was never delivered, so deleting it discards
     * data unless the application already captured it via {@link OutboxDeadEvent} or an
     * equivalent dead-letter process.
     * <p>
     * Deletes in batches of {@code quarkus.cursus.cleanup.batch-size}, each batch its own
     * transaction via {@link OutboxProcessingTransactions#deletePublishedBatch}/{@link OutboxProcessingTransactions#deleteDeadBatch}
     * — not one transaction for the whole run — so a large backlog is worked off incrementally
     * instead of one unbounded {@code DELETE} holding locks and generating replication/WAL volume
     * for the entire backlog at once.
     */
    @Scheduled(cron = "${quarkus.cursus.cleanup.cron:0 0 0 * * ?}", identity = "outbox-cleanup",
            skipExecutionIf = OutboxDisabledSkipPredicate.class)
    public void cleanupOldEvents() {
        if (!config.cleanup().enabled()) return;

        int batchSize = config.cleanup().batchSize();
        Duration retention = config.cleanup().retention();
        int published = deleteInBatches(() -> transactions.deletePublishedBatch(retention, batchSize), batchSize);
        log.infof("Outbox cleanup: deleted %s published event(s) older than %s.", published, retention);

        if (config.cleanup().deadEnabled()) {
            Duration deadRetention = config.cleanup().deadRetention();
            int dead = deleteInBatches(() -> transactions.deleteDeadBatch(deadRetention, batchSize), batchSize);
            log.infof("Outbox cleanup: deleted %s dead event(s) older than %s.", dead, deadRetention);
        }
    }

    // Repeats one batch delete (its own transaction) until a batch comes back short.
    private static int deleteInBatches(IntSupplier deleteBatch, int batchSize) {
        int total = 0;
        int deleted;
        do {
            deleted = deleteBatch.getAsInt();
            total += deleted;
        } while (deleted == batchSize);
        return total;
    }

    /**
     * Refreshes the {@code cursus.backlog.*} gauges (PENDING/FAILED/DEAD counts, oldest-PENDING
     * age) from the optional {@link OutboxStatsProvider} SPI, if the current repository
     * implements it — a no-op otherwise.
     * <p>
     * Invoked by the Quarkus scheduler on its own {@code quarkus.cursus.metrics.stats-interval} schedule
     * (default 30s), deliberately independent of {@code quarkus.cursus.polling.interval}: computing these
     * stats is a {@code GROUP BY} scan of the table and doesn't need to run on every claim cycle.
     * Skipped entirely if {@code quarkus.cursus.enabled=false} — see {@link OutboxDisabledSkipPredicate}.
     */
    @Scheduled(every = "${quarkus.cursus.metrics.stats-interval:PT30S}", identity = "outbox-stats",
            concurrentExecution = Scheduled.ConcurrentExecution.SKIP,
            skipExecutionIf = OutboxDisabledSkipPredicate.class)
    public void refreshBacklogStats() {
        if (statsProvider.isUnsatisfied()) return;

        metrics.recordBacklogStats(statsProvider.get().currentBacklogStats());
    }

    // -------------------------------------------------------------------------
    // Internal — event processing
    // -------------------------------------------------------------------------

    /**
     * Kicks off the publish. Deliberately does NOT call {@link #handlePublishFailure}
     * itself when {@code publisher.publishAsync()} throws synchronously — it only wraps
     * the exception into a failed future. Failure handling happens exactly once, in
     * {@link #awaitOutcome}, which unwraps this same
     * future via {@code .get()}. Calling {@code handlePublishFailure} here too would double
     * it (retryCount incremented twice, DB updated twice, DEAD notified twice) for any
     * publisher that fails synchronously instead of returning an already-failed future.
     * <p>
     * Each attempt runs in a send span ({@link OutboxTracing#startSend}, a no-op without
     * OpenTelemetry): the publisher gets the event with that span's context in its headers, and
     * the span ends with the attempt's outcome.
     */
    private CompletableFuture<Void> processAsyncEvent(OutboxEvent event) {
        if (event.getHeaders().containsKey(OutboxHeadersSerializer.UNREADABLE_HEADERS)) {
            return CompletableFuture.failedFuture(new OutboxPublishException("Stored headers of outbox event "
                    + event.getId() + " are not a valid JSON object; not published without them (fix the "
                    + "headers column and it is published on its next retry)"));
        }
        try {
            log.debugf("Publishing async outbox event: id=%s, type=%s, aggregateId=%s",
                    event.getId(), event.getEventType(), event.getAggregateId());

            OutboxTracing.Send send = tracing.startSend(decodeForPublishing(event));
            try {
                CompletableFuture<Void> outcome = publisher.publishAsync(send.event());
                outcome.whenComplete((ignored, failure) -> send.end(failure));
                return outcome;
            } catch (Exception ex) {
                send.end(ex);
                throw ex;
            }
        } catch (Exception ex) {
            log.debugf(ex, "Publisher threw synchronously for outbox event: id=%s, type=%s",
                    event.getId(), event.getEventType());
            return CompletableFuture.failedFuture(ex);
        }
    }

    // The publisher gets a copy with the payload decoded by the optional OutboxPayloadTransformer
    // (e.g. decrypted); the original object keeps the stored payload and is the one whose status
    // this class updates and persists. A decode failure throws into processAsyncEvent's catch,
    // i.e. it is an ordinary failed publish attempt (FAILED, then retried/DEAD).
    private OutboxEvent decodeForPublishing(OutboxEvent event) {
        if (payloadTransformer.isUnsatisfied()) return event;
        return event.withPayload(payloadTransformer.get().decode(event));
    }

    /**
     * Exponential backoff capped at {@code maxDelay}: {@code min(baseDelay * 2^previousFailures,
     * maxDelay)}. Doubles step by step and stops at the cap, so no overflow for any number of
     * attempts.
     */
    static Duration retryDelay(int previousFailures, Duration baseDelay, Duration maxDelay) {
        Duration delay = baseDelay;
        for (int i = 0; i < previousFailures && delay.compareTo(maxDelay) < 0; i++) {
            delay = delay.multipliedBy(2);
        }
        return delay.compareTo(maxDelay) > 0 ? maxDelay : delay;
    }

    // What a failed attempt stores as lastError: the exception's message, or - for one without
    // (an NPE, a bare TimeoutException) - its type, so a DEAD event always says why.
    static String failureMessage(Throwable ex) {
        return ex.getMessage() != null ? ex.getMessage() : ex.toString();
    }

    private void handlePublishFailure(OutboxEvent event, Exception ex) {
        String error = failureMessage(ex);
        event.markFailed(error,
                retryDelay(event.getRetryCount(), config.retry().baseDelay(), config.retry().maxDelay()));
        int attempts = event.getRetryCount();

        log.warnf("Failed to publish outbox event: id=%s, type=%s, aggregateId=%s, attempt=%s, error=%s",
                event.getId(), event.getEventType(), event.getAggregateId(), attempts, error);

        metrics.recordFailed(event.getEventType(), event.getAggregateType());

        // !config.retry().enabled(): if FAILED events are never reclaimed for another attempt
        // (see Retry.enabled()'s Javadoc), leaving this one FAILED would mean it's silently stuck
        // forever — no automatic retry, no DEAD monitoring, and (with the default
        // dead-blocks-aggregate ordering) no way to even notice its aggregate is blocked. Going
        // straight to DEAD instead surfaces it through the normal DEAD-monitoring channels below.
        boolean dead = attempts >= config.retry().maxAttempts() || !config.retry().enabled();
        if (dead) {
            event.markDead();
        }

        // Persist DEAD before notifying: notifyDead()'s log/metric/CDI-event layers claim the
        // event is "durably DEAD in the database" (see OutboxDeadEvent's javadoc) — that must
        // already be true by the time any observer sees it, not merely about to become true.
        // transactions.persist() runs in its own transaction and only returns after that
        // transaction has committed (or throws, propagating out of this method, if it rolled
        // back instead) — so reaching the notifyDead() call below is itself the proof that DEAD
        // is durably persisted, not merely applied to an in-memory object that might still roll
        // back later.
        transactions.persist(event);

        if (dead) {
            notifyDead(event);
        }
    }

    /**
     * Fires all three monitoring layers for a DEAD event:
     * structured log (ERROR + MDC), Micrometer counter, CDI event.
     */
    private void notifyDead(OutboxEvent event) {
        try {
            putMdc(MDC_EVENT_ID, event.getId());
            putMdc(MDC_EVENT_TYPE, event.getEventType());
            putMdc(MDC_AGGREGATE_TYPE, event.getAggregateType());
            putMdc(MDC_AGGREGATE_ID, event.getAggregateId());
            putMdc(MDC_RETRY_COUNT, String.valueOf(event.getRetryCount()));
            putMdc(MDC_LAST_ERROR, event.getLastError());

            log.errorf("[OUTBOX-DEAD] Event exceeded max retry attempts and requires manual intervention. "
                            + "eventId=%s, eventType=%s, aggregateType=%s, aggregateId=%s, attempts=%s, lastError=%s",
                    event.getId(),
                    event.getEventType(),
                    event.getAggregateType(),
                    event.getAggregateId(),
                    event.getRetryCount(),
                    event.getLastError()
            );
        } finally {
            MDC.remove(MDC_EVENT_ID);
            MDC.remove(MDC_EVENT_TYPE);
            MDC.remove(MDC_AGGREGATE_TYPE);
            MDC.remove(MDC_AGGREGATE_ID);
            MDC.remove(MDC_RETRY_COUNT);
            MDC.remove(MDC_LAST_ERROR);
        }

        metrics.recordDead(event.getEventType(), event.getAggregateType());

        // fireAsync(), not fire(): reaches @ObservesAsync handlers without blocking this thread.
        deadEventBus.fireAsync(new OutboxDeadEvent(event, event.getRetryCount()))
                .exceptionally(ex -> {
                    log.errorf(ex, "OutboxDeadEvent observer threw an exception. "
                                    + "The event is still marked DEAD in the database. Error: %s",
                            ex.getMessage());
                    return null;
                });
    }

    // JBoss LogManager's MDC rejects a null value with an NPE, which would abort notifyDead()
    // before the ERROR log, the counter and the CDI event - so a missing value is just left out.
    private static void putMdc(String key, String value) {
        if (value != null) {
            MDC.put(key, value);
        }
    }

    // -------------------------------------------------------------------------
    // Release all locks on shutdown
    // -------------------------------------------------------------------------

    /**
     * Releases this instance's own PROCESSING leases back to PENDING on graceful shutdown, via
     * {@link StaleLockRelease#releaseStaleLocks()} if the current repository implements it (a
     * no-op otherwise). Unlike stale-lock recovery (see {@link OutboxProcessingTransactions#claimBatch()})
     * — which reclaims leases that have already expired, regardless of which instance held them
     * — this runs once, immediately,
     * scoped to this instance's own in-flight leases, so another instance doesn't have to wait
     * out the full {@code quarkus.cursus.jdbc.lease-duration} before it can pick up work this
     * instance was still holding when it shut down.
     * <p>
     * Waits for a scheduled run still in progress first (bounded): once {@code shuttingDown} is set
     * it claims nothing more and hands nothing off, so it ends within about one blocking hand-off.
     * Releasing while it ran let a claim committed meanwhile outlive the instance - its outcome
     * writes then failed against storage that had shut down, and its leases stayed until they
     * expired and another instance recovered them. ShutdownEvent observers run before the
     * storage extensions shut down, so the run can still persist its outcomes.
     */
    @Shutdown
    public void shutdown() {
        shuttingDown = true;
        Duration wait = config.publish().timeout().multipliedBy(2).plusSeconds(5);
        boolean idle = false;
        try {
            idle = runLock.tryLock(wait.toMillis(), TimeUnit.MILLISECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        }
        try {
            if (!idle) {
                log.warnf("Outbox processing run still in progress after %s of shutdown; releasing this "
                        + "instance's leases anyway (instance stopping).", wait);
            }
            if (staleLockRelease.isUnsatisfied()) return;

            long released = staleLockRelease.get().releaseStaleLocks();
            if (released > 0) {
                metrics.recordReleased(released);
            }
        } finally {
            if (idle) {
                runLock.unlock();
            }
        }
    }
}
