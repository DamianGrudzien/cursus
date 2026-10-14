package io.github.damiangrudzien.outbox.core.internal;

import io.github.damiangrudzien.outbox.core.model.OutboxEvent;
import io.github.damiangrudzien.outbox.core.spi.OutboxBacklogStats;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.DistributionSummary;
import io.micrometer.core.instrument.Gauge;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import io.micrometer.core.instrument.Timer;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.time.Duration;
import java.util.concurrent.atomic.AtomicLong;

/**
 * CDI bean wrapping the outbox library's Micrometer meters, injected and called by
 * {@code OutboxProcessor} at each publish outcome (published/failed/dead), at each stale-lock
 * recovery/release, and on its own {@code quarkus.outbox.metrics.stats-interval} schedule for the backlog
 * gauges. Requires a {@link MeterRegistry} bean to be available, as provided by the
 * {@code quarkus-micrometer} extension.
 *
 * <h2>Exposed metrics</h2>
 * <pre>
 * outbox.events.published                       — counter, tags: eventType, aggregateType
 * outbox.events.failed                          — counter, tags: eventType, aggregateType
 * outbox.events.dead                            — counter, tags: eventType, aggregateType
 * outbox.events.recovered                       — counter (stale lock recoveries per cycle)
 * outbox.events.released                        — counter (leases released on shutdown)
 * outbox.publish.latency                        — timer, tags: eventType, aggregateType
 *                                                  (createdAt → confirmed publish)
 * outbox.backlog.pending                        — gauge (current PENDING count)
 * outbox.backlog.failed                         — gauge (current FAILED count)
 * outbox.backlog.dead                           — gauge (current DEAD count)
 * outbox.backlog.oldest-pending-age-seconds     — gauge (0 if no PENDING events)
 * </pre>
 * The backlog gauges and the {@code eventType}/{@code aggregateType} tags on every event-scoped
 * meter above are unbounded-cardinality by construction — both come directly from application
 * input ({@link OutboxEvent#getEventType()}/{@link OutboxEvent#getAggregateType()}), not a fixed
 * enum, so an application that puts high-cardinality values there (e.g. an id) will produce a
 * high-cardinality series here. This library does not cap or allow-list tag values.
 *
 * <h2>Prometheus scrape example</h2>
 * <pre>
 * outbox_events_dead_total{eventType="OrderCreated",aggregateType="Order"} 3.0
 * outbox_events_published_total{eventType="OrderCreated",aggregateType="Order"} 1042.0
 * outbox_events_failed_total{eventType="PaymentFailed",aggregateType="Payment"} 7.0
 * outbox_events_recovered_total 2.0
 * outbox_backlog_pending 12.0
 * outbox_backlog_oldest_pending_age_seconds 4.0
 * </pre>
 *
 * <h2>Alerting example (Prometheus alerting rule)</h2>
 * <pre>
 * alert: OutboxDeadEventsDetected
 * expr: increase(outbox_events_dead_total[5m]) > 0
 * for: 1m
 * annotations:
 *   summary: "Outbox DEAD events detected — manual intervention required"
 * </pre>
 */
@ApplicationScoped
public class OutboxMetrics {

    private static final Logger log = Logger.getLogger(OutboxMetrics.class);

    // Metric names
    public static final String METRIC_PUBLISHED  = "outbox.events.published";
    public static final String METRIC_FAILED     = "outbox.events.failed";
    public static final String METRIC_DEAD       = "outbox.events.dead";
    public static final String METRIC_RECOVERED  = "outbox.events.recovered";
    public static final String METRIC_RELEASED  = "outbox.events.released";
    public static final String METRIC_PUBLISH_LATENCY = "outbox.publish.latency";
    public static final String METRIC_CYCLE_DURATION = "outbox.polling.cycle.duration";
    public static final String METRIC_CLAIM_SIZE = "outbox.claim.size";
    public static final String METRIC_DRAIN_ITERATIONS = "outbox.polling.drain.iterations";
    public static final String METRIC_CHAIN_RELEASED = "outbox.events.chain.released";

    // Backlog gauges: a separate "outbox.backlog.*" namespace, not "outbox.events.*" — a Gauge
    // can't share a name with the Counters above (Prometheus's exposition format requires one
    // type per metric name).
    public static final String METRIC_BACKLOG_PENDING = "outbox.backlog.pending";
    public static final String METRIC_BACKLOG_FAILED  = "outbox.backlog.failed";
    public static final String METRIC_BACKLOG_DEAD    = "outbox.backlog.dead";
    public static final String METRIC_BACKLOG_OLDEST_PENDING_AGE_SECONDS = "outbox.backlog.oldest-pending-age-seconds";
    public static final String METRIC_BACKLOG_BLOCKED_AGGREGATES = "outbox.backlog.blocked-aggregates";
    public static final String METRIC_BACKLOG_BLOCKED_PENDING = "outbox.backlog.blocked-pending";

    // Tag names
    public static final String TAG_EVENT_TYPE    = "eventType";
    public static final String TAG_AGGREGATE_TYPE = "aggregateType";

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
        Gauge.builder(METRIC_BACKLOG_OLDEST_PENDING_AGE_SECONDS, oldestPendingAgeSeconds, AtomicLong::get)
                .description("Age in seconds of the oldest PENDING outbox event, 0 if there are none — "
                        + "the earliest signal that the outbox is falling behind, before anything is "
                        + "actually failing")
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
     * Increments {@code outbox.events.published}. Called by {@code OutboxProcessor} once per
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
     * Records {@code outbox.publish.latency}: the end-to-end time from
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
     * Increments {@code outbox.events.chain.released} by {@code count}: events of a
     * multi-event claim (see {@code quarkus.outbox.ordering.max-events-per-aggregate}) that were never
     * handed to the publisher because an earlier event of their aggregate failed, or the cycle's
     * publish budget ran out, and were reset to {@code PENDING} for the next claim. A separate
     * counter from {@code outbox.events.released} (shutdown lease release) because it signals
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
     * ({@code outbox.polling.cycle.duration}) and how many events its claim returned
     * ({@code outbox.claim.size}). Called by {@code OutboxProcessor} once per cycle, including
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
     * Records {@code outbox.polling.drain.iterations}: how many cycles one scheduled run of
     * {@code OutboxProcessor} executed before its drain loop stopped (1 means no follow-up cycle
     * ran). Consistently hitting the {@code quarkus.outbox.polling.drain-max-duration} budget shows up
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
     * Updates the {@code outbox.backlog.*} gauges from a fresh {@link OutboxBacklogStats}
     * snapshot. Called by {@code OutboxProcessor} on its own {@code quarkus.outbox.metrics.stats-interval}
     * schedule, not on every publish — see {@code OutboxStatsProvider}'s Javadoc for why.
     *
     * @param stats the latest backlog snapshot
     */
    public void recordBacklogStats(OutboxBacklogStats stats) {
        backlogPending.set(stats.pendingCount());
        backlogFailed.set(stats.failedCount());
        backlogDead.set(stats.deadCount());
        oldestPendingAgeSeconds.set(stats.oldestPendingAgeSeconds());
        blockedAggregates.set(stats.blockedAggregates());
        blockedPending.set(stats.blockedPendingCount());
    }

    /**
     * Increments {@code outbox.events.failed}. Called by {@code OutboxProcessor} for every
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
     * Increments {@code outbox.events.dead}. Called by {@code OutboxProcessor} once per event
     * that reaches {@code quarkus.outbox.retry.max-attempts} and transitions to {@code DEAD}, as one of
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
     * Increments {@code outbox.events.recovered} by {@code count}. Called by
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
     * Increments {@code outbox.events.released} by {@code count}. Called on application
     * shutdown after this instance's own {@code PROCESSING} locks are released back to
     * {@code PENDING} (see {@code StaleLockRelease}), so another instance can pick them up
     * immediately instead of waiting for the lease to expire. A no-op when {@code count <= 0}.
     *
     * @param count number of events released in this cycle
     */
    public void recordReleased(long count) {
        if (count > 0) {
            Counter.builder(METRIC_RELEASED)
                    .description("Outbox events released from stale PROCESSING locks")
                    .register(registry)
                    .increment(count);
        }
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
