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
 * Storage- and broker-agnostic orchestrator: the only place holding the polling, retry and DEAD
 * logic. It works through {@link OutboxRepository} and {@link OutboxEventPublisher}.
 * <p>
 * One cycle has three steps:
 * <ol>
 *   <li><b>Claim</b>, in one short transaction ({@link OutboxProcessingTransactions#claimBatch()}):
 *       recover expired leases, then claim PENDING and due FAILED events.</li>
 *   <li><b>Publish</b>, with no transaction open, so that a slow broker holds neither row locks
 *       nor a pooled connection: different aggregates concurrently, the events of one aggregate
 *       one after another ({@link #publishChains}), all against one deadline.</li>
 *   <li><b>Persist</b>: all PUBLISHED outcomes in one transaction, each failure in its own.</li>
 * </ol>
 * A scheduled run repeats the cycle while it makes progress ({@link #shouldDrainAgain}), within
 * {@code quarkus.cursus.polling.drain-max-duration}. Two more jobs delete old events
 * ({@link #cleanupOldEvents()}) and refresh the backlog gauges ({@link #refreshBacklogStats()}).
 * A DEAD event is reported through a log, a counter and a CDI event ({@link #notifyDead}).
 * Lease recovery and release are optional SPIs: without them, those steps are no-ops.
 */
@ApplicationScoped
public class OutboxProcessor {

    private static final Logger log = Logger.getLogger(OutboxProcessor.class);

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

    // Set first thing in shutdown(): no new claims, no more hand-offs.
    private volatile boolean shuttingDown;

    // Held for the whole of a scheduled run, so that shutdown() can wait for it.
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

    /**
     * One scheduled run: cycles back to back until {@link #shouldDrainAgain} says stop. Not called
     * directly; {@link OutboxDisabledSkipPredicate} skips it while the outbox is disabled.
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
     * Keys off "claimed anything", not a full batch: a few hot aggregates never fill one. And
     * partial failures don't stop the run, because a failed event only blocks its own aggregate.
     */
    private boolean shouldDrainAgain(CycleResult result, Instant drainDeadline) {
        return result.claimed() > 0
                && result.madeProgress()
                && !shuttingDown
                && !Thread.currentThread().isInterrupted()
                && Instant.now().isBefore(drainDeadline);
    }

    /**
     * One claim-publish-persist cycle. It made progress if it published something, persisted
     * without the per-event fallback and stayed within the publish budget. Otherwise draining
     * stops, and the regular retry and lease handling deals with the events on the next tick.
     */
    private CycleResult runCycle() {
        long startNanos = System.nanoTime();
        OutboxProcessingTransactions.Claim claim;
        try {
            claim = transactions.claimBatch();
        } catch (OutboxPersistenceException e) {
            if (!e.isTransientConflict()) {
                throw e;
            }
            // Lost a race with a concurrent claim and rolled back, so nothing was claimed.
            log.warnf("Outbox claim conflicted with a concurrent transaction and was rolled back; "
                    + "trying again next cycle (%s)", rootMessage(e));
            return CycleResult.EMPTY;
        }

        if (claim.size() == 0) {
            log.trace("No pending outbox events found.");
            return CycleResult.EMPTY;
        }

        log.debugf("Processing %s outbox event(s).", claim.size());
        claim.exhausted().forEach(this::reportOutOfAttempts);
        List<OutboxEvent> events = claim.toPublish();

        // One deadline for the whole cycle: sends run concurrently, so per-event timeouts would add up.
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

        metrics.recordCycle(Duration.ofNanos(System.nanoTime() - startNanos), claim.size());
        return new CycleResult(claim.size(), !published.isEmpty() && persistedCleanly && !budgetExhausted);
    }

    /**
     * A FAILED event claimed without attempts left (the configuration changed since it failed):
     * DEAD with its last error, reported like any other.
     */
    private void reportOutOfAttempts(OutboxEvent event) {
        event.markDead();
        try {
            transactions.persist(event);
        } catch (RuntimeException e) {
            log.errorf(e, "Failed to persist DEAD status of outbox event; it stays PROCESSING until its "
                    + "lease expires: id=%s, type=%s, aggregateId=%s",
                    event.getId(), event.getEventType(), event.getAggregateId());
            return;
        }
        notifyDead(event);
    }

    /**
     * Publishes a claimed batch as one chain per aggregate, in rounds: round {@code r} hands the
     * {@code r}-th event of every running chain to the publisher, then awaits them all. So
     * aggregates run concurrently, while a chain's next event waits for the broker's ack of the
     * previous one. Pipelining instead wouldn't keep order: the events of one aggregate can go to
     * different topics, and a later record can overtake an expired earlier one in the producer.
     * <p>
     * When an event fails, its chain stops: the event goes through {@link #handlePublishFailure}
     * and the later ones, never handed off, go back to PENDING without counting an attempt. The
     * same happens to everything not yet handed off once the deadline passes or shutdown starts:
     * a hand-off can block (Kafka's {@code send()} waits for the metadata of an unreachable broker),
     * so going on would hold the claims far beyond their lease. An event with an unknown outcome
     * is never released but failed, so that its own tail can't overtake it.
     */
    private void publishChains(List<OutboxEvent> events, Instant batchDeadline,
                               List<OutboxEvent> published, List<OutboxEvent> released) {
        List<Chain> running = groupIntoChains(events);

        while (!running.isEmpty()) {
            // IdentityHashMap: keyed by the chain object itself, which has no equals()/hashCode().
            Map<Chain, CompletableFuture<Void>> round = new IdentityHashMap<>();
            List<Chain> handedOff = new ArrayList<>(running.size());
            for (Chain chain : running) {
                // Once interrupted, every wait fails at once: release the rest instead.
                if (Instant.now().isBefore(batchDeadline) && !shuttingDown
                        && !Thread.currentThread().isInterrupted()) {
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

    // Keeps the claim's order across chains (first-seen aggregate first) and within each chain.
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
     * Awaits one event's attempt. On success the event is marked PUBLISHED, to be persisted with
     * the rest of the cycle; on failure it is persisted FAILED or DEAD right away.
     * <p>
     * A {@link RuntimeException} from the failure path is logged rather than propagated: it only
     * concerns this event, which stays claimed until its lease expires.
     *
     * @return {@code true} if the publish succeeded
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
            } catch (ExecutionException e) {
                // The publisher's own exception: ExecutionException's message is its toString().
                handlePublishFailure(event, e.getCause() != null ? e.getCause() : e);
            } catch (TimeoutException e) {
                handlePublishFailure(event, e);
            }
        } catch (RuntimeException unexpected) {
            if (unexpected instanceof OutboxPersistenceException persistence && persistence.isTransientConflict()) {
                // Rolled back: the event stays claimed until its lease expires, then it is retried.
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
     * Persists the cycle's PUBLISHED and released events in one transaction, falling back to one
     * transaction per event if that fails, so that a bad row can't hold back the others. An event
     * whose own transaction fails too stays PROCESSING until its lease expires: delivered again,
     * but neither lost nor overtaken.
     *
     * @return {@code true} if the shared transaction succeeded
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
     * Waits for {@code future} until {@code batchDeadline}. A known outcome counts even past the
     * deadline: it limits waiting, and a send already acknowledged must not be failed and repeated.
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
     * Deletes PUBLISHED events past their retention and, if enabled, DEAD ones, in batches of one
     * transaction each. Not called directly.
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

    // Until a batch comes back short.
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
     * Refreshes the backlog gauges, if the repository implements {@link OutboxStatsProvider}. Not
     * called directly.
     */
    @Scheduled(every = "${quarkus.cursus.metrics.stats-interval:PT30S}", identity = "outbox-stats",
            concurrentExecution = Scheduled.ConcurrentExecution.SKIP,
            skipExecutionIf = OutboxDisabledSkipPredicate.class)
    public void refreshBacklogStats() {
        if (statsProvider.isUnsatisfied()) return;

        metrics.recordBacklogStats(statsProvider.get().currentBacklogStats());
    }

    /**
     * Starts one attempt, in a send span ({@link OutboxTracing#startSend}). A synchronous failure
     * only becomes a failed future: {@link #awaitOutcome} handles every failure, exactly once.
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
            } catch (Throwable ex) {
                send.end(ex);
                throw ex;
            }
        } catch (VirtualMachineError fatal) {
            throw fatal;
        } catch (Throwable ex) {
            // An Error from a broken client (NoClassDefFoundError, say) fails this attempt like an
            // exception, so that the cycle still records the outcomes it already has.
            log.debugf(ex, "Publisher threw synchronously for outbox event: id=%s, type=%s",
                    event.getId(), event.getEventType());
            return CompletableFuture.failedFuture(ex);
        }
    }

    // The publisher gets a decoded copy; the stored form stays on the event whose status is tracked.
    private OutboxEvent decodeForPublishing(OutboxEvent event) {
        if (payloadTransformer.isUnsatisfied()) return event;
        return event.withPayload(payloadTransformer.get().decode(event));
    }

    /**
     * {@code min(baseDelay * 2^previousFailures, maxDelay)}, doubling step by step so that it can't
     * overflow.
     */
    static Duration retryDelay(int previousFailures, Duration baseDelay, Duration maxDelay) {
        Duration delay = baseDelay;
        for (int i = 0; i < previousFailures && delay.compareTo(maxDelay) < 0; i++) {
            delay = delay.multipliedBy(2);
        }
        return delay.compareTo(maxDelay) > 0 ? maxDelay : delay;
    }

    // The exception's message or, without one (an NPE), its type: a DEAD event always says why.
    static String failureMessage(Throwable ex) {
        return ex.getMessage() != null ? ex.getMessage() : ex.toString();
    }

    private void handlePublishFailure(OutboxEvent event, Throwable ex) {
        String error = failureMessage(ex);
        event.markFailed(error,
                retryDelay(event.getRetryCount(), config.retry().baseDelay(), config.retry().maxDelay()));
        int attempts = event.getRetryCount();

        log.warnf("Failed to publish outbox event: id=%s, type=%s, aggregateId=%s, attempt=%s, error=%s",
                event.getId(), event.getEventType(), event.getAggregateId(), attempts, error);

        metrics.recordFailed(event.getEventType(), event.getAggregateType());

        // With retries off this event would never be claimed again: DEAD at least reports it.
        boolean dead = attempts >= config.retry().maxAttempts() || !config.retry().enabled();
        if (dead) {
            event.markDead();
        }

        // Before notifying: persist() returns after its commit, so observers see a durable DEAD.
        transactions.persist(event);

        if (dead) {
            notifyDead(event);
        }
    }

    /**
     * Reports a DEAD event: an ERROR log with MDC fields, a counter and a CDI event.
     */
    private void notifyDead(OutboxEvent event) {
        try {
            putMdc(MDC_EVENT_ID, event.getId());
            putMdc(MDC_EVENT_TYPE, event.getEventType());
            putMdc(MDC_AGGREGATE_TYPE, event.getAggregateType());
            putMdc(MDC_AGGREGATE_ID, event.getAggregateId());
            putMdc(MDC_RETRY_COUNT, String.valueOf(event.getRetryCount()));
            putMdc(MDC_LAST_ERROR, event.getLastError());

            log.errorf("[OUTBOX-DEAD] Event is DEAD after its last attempt and requires manual intervention. "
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

        // fireAsync(): fire() would skip @ObservesAsync observers, and block this thread.
        deadEventBus.fireAsync(new OutboxDeadEvent(event, event.getRetryCount()))
                .exceptionally(ex -> {
                    log.errorf(ex, "OutboxDeadEvent observer threw an exception. "
                                    + "The event is still marked DEAD in the database. Error: %s",
                            ex.getMessage());
                    return null;
                });
    }

    // JBoss LogManager's MDC throws on a null value, which would abort the notification.
    private static void putMdc(String key, String value) {
        if (value != null) {
            MDC.put(key, value);
        }
    }

    /**
     * Releases this instance's leases on graceful shutdown, so that other instances don't have to
     * wait for them to expire. First waits, within a bound, for the run in progress: released while
     * it ran, a claim committed meanwhile would outlive the instance. ShutdownEvent observers run
     * before the storage extensions stop, so that run can still persist its outcomes.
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
