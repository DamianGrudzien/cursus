package io.github.damiangrudzien.cursus.core.internal;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.spi.OutboxBacklogStats;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import java.time.Duration;
import java.time.Instant;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicLong;

/**
 * CDI bean wrapping the outbox library's Micrometer meters, injected and called by
 * {@code OutboxProcessor} at each publish outcome (published/failed/dead), at each stale-lock
 * recovery/release, and on its own {@code quarkus.cursus.metrics.stats-interval} schedule for the backlog
 * gauges. Requires a {@link MeterRegistry} bean to be available, as provided by the
 * {@code quarkus-micrometer} extension.
 *
 * <h2>Exposed metrics</h2>
 * Names and tags follow Micrometer's convention (lower case, dot-separated, units as base units);
 * each registry renders them its own way, e.g. Prometheus as {@code cursus_events_dead_total} and
 * {@code event_type}.
 * <pre>
 * cursus.events.published               — counter, tags: event.type, aggregate.type
 * cursus.events.failed                  — counter, tags: event.type, aggregate.type
 * cursus.events.dead                    — counter, tags: event.type, aggregate.type
 * cursus.events.recovered               — counter (expired leases reset to PENDING)
 * cursus.events.released                — counter (leases released on shutdown)
 * cursus.events.chain.released          — counter (chain events reset to PENDING unsent)
 * cursus.publish.latency                — timer, tags: event.type, aggregate.type
 *                                          (createdAt → confirmed publish)
 * cursus.polling.cycle.duration         — timer (one claim-publish-persist cycle)
 * cursus.polling.drain.iterations       — summary (cycles per scheduled run)
 * cursus.claim.size                     — summary (events claimed per cycle)
 * cursus.backlog.pending                — gauge (current PENDING count)
 * cursus.backlog.failed                 — gauge (current FAILED count)
 * cursus.backlog.dead                   — gauge (current DEAD count)
 * cursus.backlog.oldest.pending.age     — gauge, seconds (0 if no PENDING events)
 * cursus.backlog.blocked.aggregates     — gauge (aggregates held back by a FAILED/DEAD event)
 * cursus.backlog.blocked.pending        — gauge (PENDING events of those aggregates)
 * </pre>
 * The {@code event.type}/{@code aggregate.type} tags are unbounded-cardinality by construction —
 * both come directly from application input ({@link OutboxEvent#getEventType()}/
 * {@link OutboxEvent#getAggregateType()}), not a fixed enum, so an application that puts
 * high-cardinality values there (e.g. an id) will produce a high-cardinality series here. This
 * library does not cap or allow-list tag values.
 *
 * <h2>Prometheus scrape example</h2>
 * <pre>
 * cursus_events_dead_total{event_type="OrderCreated",aggregate_type="Order"} 3.0
 * cursus_events_published_total{event_type="OrderCreated",aggregate_type="Order"} 1042.0
 * cursus_events_failed_total{event_type="PaymentFailed",aggregate_type="Payment"} 7.0
 * cursus_events_recovered_total 2.0
 * cursus_backlog_pending 12.0
 * cursus_backlog_oldest_pending_age_seconds 4.0
 * </pre>
 *
 * <h2>Alerting example (Prometheus alerting rule)</h2>
 * <pre>
 * alert: OutboxDeadEventsDetected
 * expr: increase(cursus_events_dead_total[5m]) > 0
 * for: 1m
 * annotations:
 *   summary: "Outbox DEAD events detected — manual intervention required"
 * </pre>
 */
@ApplicationScoped
public class OutboxMetrics {

    // Metric names
    public static final String METRIC_PUBLISHED  = "cursus.events.published";
    public static final String METRIC_FAILED     = "cursus.events.failed";
    public static final String METRIC_DEAD       = "cursus.events.dead";
    public static final String METRIC_RECOVERED  = "cursus.events.recovered";
    public static final String METRIC_RELEASED   = "cursus.events.released";
    public static final String METRIC_PUBLISH_LATENCY = "cursus.publish.latency";
    public static final String METRIC_CYCLE_DURATION = "cursus.polling.cycle.duration";
    public static final String METRIC_CLAIM_SIZE = "cursus.claim.size";
    public static final String METRIC_DRAIN_ITERATIONS = "cursus.polling.drain.iterations";
    public static final String METRIC_CHAIN_RELEASED = "cursus.events.chain.released";

    // Backlog gauges: a separate "cursus.backlog.*" namespace, not "cursus.events.*" — a Gauge
    // can't share a name with the Counters above (Prometheus's exposition format requires one
    // type per metric name).
    public static final String METRIC_BACKLOG_PENDING = "cursus.backlog.pending";
    public static final String METRIC_BACKLOG_FAILED  = "cursus.backlog.failed";
    public static final String METRIC_BACKLOG_DEAD    = "cursus.backlog.dead";
    public static final String METRIC_BACKLOG_OLDEST_PENDING_AGE = "cursus.backlog.oldest.pending.age";
    public static final String METRIC_BACKLOG_BLOCKED_AGGREGATES = "cursus.backlog.blocked.aggregates";
    public static final String METRIC_BACKLOG_BLOCKED_PENDING = "cursus.backlog.blocked.pending";

    // Tag names
    public static final String TAG_EVENT_TYPE     = "event.type";
    public static final String TAG_AGGREGATE_TYPE = "aggregate.type";

    private final MeterRegistry registry;

    // Backing fields for the backlog gauges: Micrometer Gauges read a live value from a supplier
    // on every scrape rather than being pushed to, so these are registered once (in the
    // constructor) wrapping an AtomicLong, and recordBacklogStats() just updates the AtomicLong's
    // value whenever OutboxProcessor's stats-refresh job runs.
    private final AtomicLong backlogPending = new AtomicLong(0);
    private final AtomicLong backlogFailed = new AtomicLong(0);
    private final AtomicLong backlogDead = new AtomicLong(0);
    private final AtomicLong oldestPendingAgeSeconds = new AtomicLong(0);
    private final AtomicLong blockedAggregates = new AtomicLong(0);
    private final AtomicLong blockedPending = new AtomicLong(0);

    // The snapshot behind the gauges, also read by OutboxHealthCheck (so a health probe never
    // queries the storage). Null until the first refresh.
    private volatile BacklogMeasurement latestBacklog;

    /** The latest backlog snapshot and when it was taken. */
    public record BacklogMeasurement(OutboxBacklogStats stats, Instant measuredAt) {
    }

    @Inject
    public OutboxMetrics(MeterRegistry registry) {
        this.registry = registry;

        Gauge.builder(METRIC_BACKLOG_PENDING, backlogPending, AtomicLong::get)
                .description("Current number of PENDING outbox events awaiting a publish attempt")
                .register(registry);
        Gauge.builder(METRIC_BACKLOG_FAILED, backlogFailed, AtomicLong::get)
                .description("Current number of FAILED outbox events awaiting a retry")
                .register(registry);
        Gauge.builder(METRIC_BACKLOG_DEAD, backlogDead, AtomicLong::get)
                .description("Current number of DEAD outbox events requiring manual intervention")
                .register(registry);
        Gauge.builder(METRIC_BACKLOG_OLDEST_PENDING_AGE, oldestPendingAgeSeconds, AtomicLong::get)
                .description("Age of the oldest PENDING outbox event, 0 if there are none — "
                        + "the earliest signal that the outbox is falling behind, before anything is "
                        + "actually failing")
                .baseUnit("seconds")
                .register(registry);
        Gauge.builder(METRIC_BACKLOG_BLOCKED_AGGREGATES, blockedAggregates, AtomicLong::get)
                .description("Aggregates whose PENDING events wait behind a FAILED (or blocking DEAD) event "
                        + "of the same aggregate — held back by the per-aggregate ordering guarantee")
                .register(registry);
        Gauge.builder(METRIC_BACKLOG_BLOCKED_PENDING, blockedPending, AtomicLong::get)
                .description("PENDING outbox events waiting behind a FAILED (or blocking DEAD) event of "
                        + "their aggregate")
                .register(registry);
    }

    /**
     * Increments {@code cursus.events.published}. Called by {@code OutboxProcessor} once per
     * event that transitions to {@code PUBLISHED} in the current polling cycle.
     *
     * @param eventType     {@link OutboxEvent#getEventType()} of the published event
     * @param aggregateType {@link OutboxEvent#getAggregateType()} of the published event
     */
    public void recordPublished(String eventType, String aggregateType) {
        counter(METRIC_PUBLISHED, "Successfully published outbox events",
                eventType, aggregateType).increment();
    }

    /**
     * Records {@code cursus.publish.latency}: the end-to-end time from
     * {@link OutboxEvent#getCreatedAt()} to the moment {@code OutboxProcessor} confirmed a
     * successful publish. Unlike the event counters, this survives a healthy-looking outbox that
     * is nonetheless publishing everything late (e.g. a growing backlog from an undersized
     * {@code batch-size}, or a slow-but-not-failing broker) — none of the counters above change
     * shape in that scenario, since nothing is actually failing.
     *
     * @param eventType     {@link OutboxEvent#getEventType()} of the published event
     * @param aggregateType {@link OutboxEvent#getAggregateType()} of the published event
     * @param latency       time between event creation and confirmed publish
     */
    public void recordPublishLatency(String eventType, String aggregateType, Duration latency) {
        Timer.builder(METRIC_PUBLISH_LATENCY)
                .description("End-to-end time from OutboxEvent creation to confirmed publish")
                .tags(Tags.of(
                        TAG_EVENT_TYPE,     sanitize(eventType),
                        TAG_AGGREGATE_TYPE, sanitize(aggregateType)
                ))
                .register(registry)
                .record(latency);
    }

    /**
     * Increments {@code cursus.events.chain.released} by {@code count}: events of a
     * multi-event claim (see {@code quarkus.cursus.ordering.max-events-per-aggregate}) that were never
     * handed to the publisher because an earlier event of their aggregate failed, or the cycle's
     * publish budget ran out, and were reset to {@code PENDING} for the next claim. A separate
     * counter from {@code cursus.events.released} (shutdown lease release) because it signals
     * something different: a chain cut short, usually by a failing or slow broker. A no-op when
     * {@code count <= 0}.
     *
     * @param count number of events released
     */
    public void recordChainReleased(long count) {
        if (count > 0) {
            Counter.builder(METRIC_CHAIN_RELEASED)
                    .description("Outbox chain events released back to PENDING without a publish attempt")
                    .register(registry)
                    .increment(count);
        }
    }

    /**
     * Records one claim-publish-persist cycle: its wall-clock duration
     * ({@code cursus.polling.cycle.duration}) and how many events its claim returned
     * ({@code cursus.claim.size}). Called by {@code OutboxProcessor} once per cycle, including
     * every follow-up cycle of a drain run. The cycle duration is what bounds per-aggregate
     * throughput while draining (roughly one event per aggregate per cycle), so a rising value
     * here is the first thing to check when a hot aggregate's backlog stops shrinking.
     *
     * @param duration wall-clock time of the cycle
     * @param claimed  number of events claimed at the start of the cycle
     */
    public void recordCycle(Duration duration, int claimed) {
        Timer.builder(METRIC_CYCLE_DURATION)
                .description("Wall-clock time of one outbox claim-publish-persist cycle")
                .register(registry)
                .record(duration);
        DistributionSummary.builder(METRIC_CLAIM_SIZE)
                .description("Number of outbox events claimed per cycle")
                .register(registry)
                .record(claimed);
    }

    /**
     * Records {@code cursus.polling.drain.iterations}: how many cycles one scheduled run of
     * {@code OutboxProcessor} executed before its drain loop stopped (1 means no follow-up cycle
     * ran). Consistently hitting the {@code quarkus.cursus.polling.drain-max-duration} budget shows up
     * here as a high, flat distribution.
     *
     * @param iterations number of cycles executed in the scheduled run
     */
    public void recordDrainIterations(int iterations) {
        DistributionSummary.builder(METRIC_DRAIN_ITERATIONS)
                .description("Number of claim-publish-persist cycles per scheduled outbox run")
                .register(registry)
                .record(iterations);
    }

    /**
     * Updates the {@code cursus.backlog.*} gauges from a fresh {@link OutboxBacklogStats}
     * snapshot. Called by {@code OutboxProcessor} on its own {@code quarkus.cursus.metrics.stats-interval}
     * schedule, not on every publish — see {@code OutboxStatsProvider}'s Javadoc for why.
     *
     * @param stats the latest backlog snapshot
     */
    public void recordBacklogStats(OutboxBacklogStats stats) {
        latestBacklog = new BacklogMeasurement(stats, Instant.now());
        backlogPending.set(stats.pendingCount());
        backlogFailed.set(stats.failedCount());
        backlogDead.set(stats.deadCount());
        oldestPendingAgeSeconds.set(stats.oldestPendingAgeSeconds());
        blockedAggregates.set(stats.blockedAggregates());
        blockedPending.set(stats.blockedPendingCount());
    }

    /**
     * Increments {@code cursus.events.failed}. Called by {@code OutboxProcessor} for every
     * failed publish attempt, including the final one that also transitions the event to
     * {@code DEAD} (in which case {@link #recordDead(String, String)} is incremented too, for
     * the same attempt).
     *
     * @param eventType     {@link OutboxEvent#getEventType()} of the failed event
     * @param aggregateType {@link OutboxEvent#getAggregateType()} of the failed event
     */
    public void recordFailed(String eventType, String aggregateType) {
        counter(METRIC_FAILED, "Failed outbox event publish attempts",
                eventType, aggregateType).increment();
    }

    /**
     * Increments {@code cursus.events.dead}. Called by {@code OutboxProcessor} once per event
     * that reaches {@code quarkus.cursus.retry.max-attempts} and transitions to {@code DEAD}, as one of
     * the three monitoring layers fired alongside the structured ERROR log and the
     * {@code OutboxDeadEvent} CDI event.
     *
     * @param eventType     {@link OutboxEvent#getEventType()} of the dead event
     * @param aggregateType {@link OutboxEvent#getAggregateType()} of the dead event
     */
    public void recordDead(String eventType, String aggregateType) {
        counter(METRIC_DEAD, "Outbox events that reached DEAD status and require manual intervention",
                eventType, aggregateType).increment();
    }

    /**
     * Increments {@code cursus.events.recovered} by {@code count}. Called by
     * {@code OutboxProcessor} at the start of each polling cycle after stale-lock recovery
     * (see {@code StaleLockRecoverable}) resets one or more expired {@code PROCESSING} leases
     * back to {@code PENDING}. A no-op when {@code count <= 0} — the counter is never
     * registered/incremented for a cycle with nothing to recover.
     *
     * @param count number of events recovered in this cycle
     */
    public void recordRecovered(long count) {
        if (count > 0) {
            Counter.builder(METRIC_RECOVERED)
                    .description("Outbox events recovered from stale PROCESSING locks")
                    .register(registry)
                    .increment(count);
        }
    }

    /**
     * Increments {@code cursus.events.released} by {@code count}. Called on application
     * shutdown after this instance's own {@code PROCESSING} locks are released back to
     * {@code PENDING} (see {@code StaleLockRelease}), so another instance can pick them up
     * immediately instead of waiting for the lease to expire. A no-op when {@code count <= 0}.
     *
     * @param count number of events released in this cycle
     */
    public void recordReleased(long count) {
        if (count > 0) {
            Counter.builder(METRIC_RELEASED)
                    .description("Outbox events whose leases were released back to PENDING on shutdown")
                    .register(registry)
                    .increment(count);
        }
    }

    /**
     * The snapshot the {@code cursus.backlog.*} gauges currently show, refreshed every
     * {@code quarkus.cursus.metrics.stats-interval}; empty until the first refresh (and for good
     * with a repository that has no {@code OutboxStatsProvider}, or with the outbox disabled).
     */
    public Optional<BacklogMeasurement> latestBacklog() {
        return Optional.ofNullable(latestBacklog);
    }

    // -------------------------------------------------------------------------
    // Internal
    // -------------------------------------------------------------------------

    private Counter counter(String name, String description, String eventType, String aggregateType) {
        return Counter.builder(name)
                .description(description)
                .tags(Tags.of(
                        TAG_EVENT_TYPE,     sanitize(eventType),
                        TAG_AGGREGATE_TYPE, sanitize(aggregateType)
                ))
                .register(registry);
    }

    /** Ensures tag values are never null — Micrometer throws on null tags. */
    private String sanitize(String value) {
        return value != null ? value : "unknown";
    }
}
