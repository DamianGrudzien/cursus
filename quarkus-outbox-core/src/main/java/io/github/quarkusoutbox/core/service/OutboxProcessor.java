package io.github.quarkusoutbox.core.service;

import io.github.quarkusoutbox.core.config.OutboxConfig;
import io.github.quarkusoutbox.core.model.OutboxEvent;
import io.github.quarkusoutbox.core.monitoring.OutboxDeadEvent;
import io.github.quarkusoutbox.core.monitoring.OutboxMetrics;
import io.github.quarkusoutbox.core.spi.*;
import io.quarkus.runtime.Shutdown;
import io.quarkus.scheduler.Scheduled;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Event;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import lombok.extern.slf4j.Slf4j;
import org.slf4j.MDC;

import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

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
 *   <li><b>Crash recovery</b> — reset PROCESSING rows with expired leases → PENDING, via the
 *       optional {@link StaleLockRecoverable} SPI</li>
 *   <li>Claim PENDING events (up to {@code outbox.polling.batch-size})</li>
 *   <li>If {@code outbox.retry.enabled}, claim FAILED events within
 *       {@code outbox.retry.max-attempts} to fill the rest of the batch</li>
 *   <li>For each event: publish → on success PUBLISHED, on failure FAILED</li>
 *   <li>If retryCount >= {@code outbox.retry.max-attempts} → DEAD + log ERROR + Micrometer +
 *       CDI event</li>
 * </ol>
 * This job runs on the {@code @Scheduled} interval configured by
 * {@code outbox.polling.interval} (default 5s), each run wrapped in its own single
 * {@code @Transactional(REQUIRED)} transaction shared by every claim/update in that cycle. A
 * separate {@code @Scheduled} cron job, {@link #cleanupOldEvents()}
 * ({@code outbox.cleanup.cron}), deletes old PUBLISHED (and, opt-in, DEAD) rows in its own
 * transaction. Both jobs no-op entirely while {@code outbox.enabled=false}.
 *
 * <h2>Monitoring on DEAD events</h2>
 * Three layers fire simultaneously (see {@link #notifyDead(OutboxEvent)}):
 * <ul>
 *   <li><b>Log ERROR with MDC</b> — structured fields for log aggregation (Loki, ELK)</li>
 *   <li><b>Micrometer counter</b> — {@code outbox.events.dead} for Prometheus alerting</li>
 *   <li><b>CDI Event</b> — {@link OutboxDeadEvent} for custom application-level handlers</li>
 * </ul>
 *
 * <h2>Stale lock handling</h2>
 * Both {@link StaleLockRecoverable} (checked at the start of every polling cycle) and
 * {@link StaleLockRelease} (checked once on {@link #shutdown()}) are optional SPIs, looked up
 * via CDI {@link Instance}: a repository that doesn't use lease-based locking simply doesn't
 * implement them, and the corresponding step becomes a no-op rather than failing.
 */
@Slf4j
@ApplicationScoped
public class OutboxProcessor {

    // MDC keys used in structured logs for DEAD events
    private static final String MDC_EVENT_ID = "outbox.eventId";
    private static final String MDC_EVENT_TYPE = "outbox.eventType";
    private static final String MDC_AGGREGATE_TYPE = "outbox.aggregateType";
    private static final String MDC_AGGREGATE_ID = "outbox.aggregateId";
    private static final String MDC_RETRY_COUNT = "outbox.retryCount";
    private static final String MDC_LAST_ERROR = "outbox.lastError";

    private final OutboxRepository repository;
    private final OutboxEventPublisher publisher;
    private final OutboxConfig config;
    private final OutboxMetrics metrics;
    private final Event<OutboxDeadEvent> deadEventBus;
    private final Instance<StaleLockRecoverable> staleLockRecoverable;
    private final Instance<StaleLockRelease> staleLockRelease;

    @Inject
    public OutboxProcessor(OutboxRepository repository,
                           OutboxEventPublisher publisher,
                           OutboxConfig config,
                           OutboxMetrics metrics,
                           Event<OutboxDeadEvent> deadEventBus,
                           Instance<StaleLockRecoverable> staleLockRecoverable,
                           Instance<StaleLockRelease> staleLockRelease) {
        this.repository = repository;
        this.publisher = publisher;
        this.config = config;
        this.metrics = metrics;
        this.deadEventBus = deadEventBus;
        this.staleLockRecoverable = staleLockRecoverable;
        this.staleLockRelease = staleLockRelease;
    }

    // -------------------------------------------------------------------------
    // Scheduled jobs
    // -------------------------------------------------------------------------

    /**
     * Runs one polling cycle: recovers stale locks, claims a batch of PENDING (and, if retry is
     * enabled, FAILED) events, and publishes each of them, persisting the outcome of every
     * attempt before the transaction commits.
     * <p>
     * Invoked by the Quarkus scheduler every {@code outbox.polling.interval}; not intended to be
     * called directly. The whole cycle — every claim and every {@link OutboxRepository#update}
     * for events in the batch — runs inside a single {@code @Transactional(REQUIRED)}
     * transaction, so a claimed-but-unfinalized event is never left half-updated: it either
     * commits with its final status or the whole batch rolls back and the events revert to
     * claimable on the next cycle. A no-op if {@code outbox.enabled=false}.
     */
    @Scheduled(every = "${outbox.polling.interval:PT5S}", identity = "outbox-processor")
    @Transactional(Transactional.TxType.REQUIRED)
    public void processOutbox() {
        if (!config.enabled()) return;

        // Step 1: recover stale locks before claiming new events
        recoverStaleLocks();

        int batchSize = config.polling().batchSize();

        // Step 2: claim PENDING events
        List<OutboxEvent> events = new ArrayList<>(repository.findPendingEvents(batchSize));

        // Step 3: optionally claim FAILED events for retry
        if (config.retry().enabled()) {
            int remaining = batchSize - events.size();
            if (remaining > 0) {
                events.addAll(repository.findFailedEvents(remaining, config.retry().maxAttempts()));
            }
        }

        if (events.isEmpty()) {
            log.trace("No pending outbox events found.");
            return;
        }

        log.debug("Processing {} outbox event(s).", events.size());
        // IdentityHashMap, deliberately: OutboxEvent has no equals()/hashCode() override, so a
        // plain HashMap already keys on reference identity today — using IdentityHashMap makes
        // that reliance explicit and keeps this map correct even if OutboxEvent ever gains a
        // value-based equals()/hashCode() (e.g. via a future @EqualsAndHashCode/@Data), which
        // would otherwise silently start merging distinct events with equal field values.
        Map<OutboxEvent, CompletableFuture<Void>> mapEvents = new IdentityHashMap<>();
        events.forEach((event) -> {
            CompletableFuture<Void> asyncEvent = this.processAsyncEvent(event);
            mapEvents.putIfAbsent(event, asyncEvent);
        });
        mapEvents.forEach((event, voidCompletableFuture) -> {
            // Every event in the batch is finalized inside the SAME JTA transaction
            // (processOutbox() is @Transactional). An unexpected RuntimeException escaping
            // this lambda (e.g. an overflow in markFailed's backoff math, a broken
            // MeterRegistry, a bug in a custom publisher/repository) would propagate out of
            // processOutbox() and roll back the whole transaction — including the
            // repository.update() calls already made for events earlier in this same batch
            // that were genuinely published to the real broker. Those rows would revert to
            // PROCESSING and get republished on the next cycle: a duplicate delivery for the
            // entire batch, not just the event that misbehaved. Catching RuntimeException
            // here (Error is intentionally left to propagate — a JVM-level failure should
            // still abort the transaction) keeps one bad event from taking the rest down.
            try {
                try {
                    voidCompletableFuture.get(config.publish().timeoutSeconds(), TimeUnit.SECONDS);
                    event.markPublished();
                    repository.update(event);

                    metrics.recordPublished(event.getEventType(), event.getAggregateType());
                    log.info("Outbox event published: id={}, type={}, aggregateId={}",
                            event.getId(), event.getEventType(), event.getAggregateId());

                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                    handlePublishFailure(event, e);
                } catch (ExecutionException | TimeoutException e) {
                    handlePublishFailure(event, e);
                }
            } catch (RuntimeException unexpected) {
                log.error("Unexpected error while finalizing outbox event; skipping it for this " +
                                "cycle without rolling back the rest of the batch: id={}, type={}, aggregateId={}",
                        event.getId(), event.getEventType(), event.getAggregateId(), unexpected);
            }
        });
    }

    /**
     * Deletes PUBLISHED events older than {@code outbox.cleanup.retention-days}, and, only when
     * {@code outbox.cleanup.dead-enabled} is set, DEAD events older than
     * {@code outbox.cleanup.dead-retention-days}.
     * <p>
     * Invoked by the Quarkus scheduler on the {@code outbox.cleanup.cron} schedule; not
     * intended to be called directly. A no-op if {@code outbox.enabled=false} or
     * {@code outbox.cleanup.enabled=false}. DEAD cleanup stays opt-in because a DEAD event was
     * never delivered, so deleting it discards data unless the application already captured it
     * via {@link OutboxDeadEvent} or an equivalent dead-letter process.
     */
    @Scheduled(cron = "${outbox.cleanup.cron:0 0 0 * * ?}", identity = "outbox-cleanup")
    @Transactional(Transactional.TxType.REQUIRED)
    public void cleanupOldEvents() {
        if (!config.enabled() || !config.cleanup().enabled()) return;

        int deletedPublished = repository.deletePublishedOlderThan(config.cleanup().retentionDays());
        log.info("Outbox cleanup: deleted {} published event(s) older than {} day(s).",
                deletedPublished, config.cleanup().retentionDays());

        // DEAD events are opt-in: they were never delivered, so deleting them loses data
        // unless the application captured them via OutboxDeadEvent / a dead-letter process.
        if (config.cleanup().deadEnabled()) {
            int deletedDead = repository.deleteDeadOlderThan(config.cleanup().deadRetentionDays());
            log.info("Outbox cleanup: deleted {} dead event(s) older than {} day(s).",
                    deletedDead, config.cleanup().deadRetentionDays());
        }
    }

    // -------------------------------------------------------------------------
    // Internal — event processing
    // -------------------------------------------------------------------------

    /**
     * Kicks off the publish. Deliberately does NOT call {@link #handlePublishFailure}
     * itself when {@code publisher.publishAsync()} throws synchronously — it only wraps
     * the exception into a failed future. Failure handling happens exactly once, in the
     * {@code mapEvents.forEach} loop in {@link #processOutbox()}, which unwraps this same
     * future via {@code .get()}. Calling {@code handlePublishFailure} here too would double
     * it (retryCount incremented twice, DB updated twice, DEAD notified twice) for any
     * publisher that fails synchronously instead of returning an already-failed future.
     */
    private CompletableFuture<Void> processAsyncEvent(OutboxEvent event) {
        try {
            log.debug("Publishing async outbox event: id={}, type={}, aggregateId={}",
                    event.getId(), event.getEventType(), event.getAggregateId());

            return publisher.publishAsync(event);
        } catch (Exception ex) {
            log.debug("Publisher threw synchronously for outbox event: id={}, type={}",
                    event.getId(), event.getEventType(), ex);
            return CompletableFuture.failedFuture(ex);
        }
    }

    private void handlePublishFailure(OutboxEvent event, Exception ex) {
        event.markFailed(ex.getMessage(), config.retry().baseDelay());
        int attempts = event.getRetryCount();

        log.warn("Failed to publish outbox event: id={}, type={}, aggregateId={}, attempt={}, error={}",
                event.getId(), event.getEventType(), event.getAggregateId(), attempts, ex.getMessage());

        metrics.recordFailed(event.getEventType(), event.getAggregateType());

        if (attempts >= config.retry().maxAttempts()) {
            event.markDead();
            notifyDead(event);
        }

        repository.update(event);
    }

    /**
     * Fires all three monitoring layers for a DEAD event:
     * structured log (ERROR + MDC), Micrometer counter, CDI event.
     */
    private void notifyDead(OutboxEvent event) {
        // Layer 1: Structured log with MDC — searchable in Loki / ELK
        try {
            MDC.put(MDC_EVENT_ID, event.getId());
            MDC.put(MDC_EVENT_TYPE, event.getEventType());
            MDC.put(MDC_AGGREGATE_TYPE, event.getAggregateType());
            MDC.put(MDC_AGGREGATE_ID, event.getAggregateId());
            MDC.put(MDC_RETRY_COUNT, String.valueOf(event.getRetryCount()));
            MDC.put(MDC_LAST_ERROR, event.getLastError());

            log.error(
                    "[OUTBOX-DEAD] Event exceeded max retry attempts and requires manual intervention. " +
                            "eventId={}, eventType={}, aggregateType={}, aggregateId={}, attempts={}, lastError={}",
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

        // Layer 2: Micrometer counter — triggers Prometheus alert
        metrics.recordDead(event.getEventType(), event.getAggregateType());

        // Layer 3: CDI event — application-level custom handler (Slack, DLQ, PagerDuty, etc.)
        // fireAsync() is used (not fire()) so that @ObservesAsync handlers — the recommended
        // pattern for slow I/O like webhooks — actually receive the event. fire() only
        // triggers synchronous @Observes handlers and would silently skip async ones.
        // This does not block the polling thread; failures are logged, never propagated.
        deadEventBus.fireAsync(new OutboxDeadEvent(event, event.getRetryCount()))
                .exceptionally(ex -> {
                    log.error("OutboxDeadEvent observer threw an exception. " +
                                    "The event is still marked DEAD in the database. Error: {}",
                            ex.getMessage(), ex);
                    return null;
                });
    }

    // -------------------------------------------------------------------------
    // Internal — stale lock recovery
    // -------------------------------------------------------------------------

    /**
     * Delegates to {@link StaleLockRecoverable#recoverStaleLocks()} if the current repository
     * implements it; a plain no-op otherwise, since not every storage backend uses lease-based
     * locking.
     */
    private void recoverStaleLocks() {
        if (staleLockRecoverable.isUnsatisfied()) return;

        long recovered = staleLockRecoverable.get().recoverStaleLocks();
        if (recovered > 0) {
            metrics.recordRecovered(recovered);
        }
    }

    // -------------------------------------------------------------------------
    // Release all locks on shutdown
    // -------------------------------------------------------------------------

    /**
     * Releases this instance's own PROCESSING leases back to PENDING on graceful shutdown, via
     * {@link StaleLockRelease#releaseStaleLocks()} if the current repository implements it (a
     * no-op otherwise). Unlike {@link #recoverStaleLocks()} — which reclaims leases that have
     * already expired, regardless of which instance held them — this runs once, immediately,
     * scoped to this instance's own in-flight leases, so another instance doesn't have to wait
     * out the full {@code outbox.jdbc.lease-duration-seconds} before it can pick up work this
     * instance was still holding when it shut down.
     */
    @Shutdown
    public void shutdown() {
        if (staleLockRelease.isUnsatisfied()) return;

        long released = staleLockRelease.get().releaseStaleLocks();
        if (released > 0) {
            metrics.recordReleased(released);
        }
    }
}
