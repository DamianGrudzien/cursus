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
 * The library's Micrometer meters. Names and tags follow Micrometer's convention; each registry
 * renders them its own way, e.g. Prometheus as {@code cursus_events_dead_total} and
 * {@code event_type}.
 * <pre>
 * cursus.events.published               counter, tags: event.type, aggregate.type
 * cursus.events.failed                  counter, tags: event.type, aggregate.type
 * cursus.events.dead                    counter, tags: event.type, aggregate.type
 * cursus.events.recovered               counter: expired leases reset to PENDING
 * cursus.events.released                counter: leases released on shutdown
 * cursus.events.chain.released          counter: claimed events released to PENDING unsent
 * cursus.publish.latency                timer, tags: event.type, aggregate.type
 * cursus.polling.cycle.duration         timer: one claim-publish-persist cycle
 * cursus.polling.drain.iterations       summary: cycles per scheduled run
 * cursus.claim.size                     summary: events claimed per cycle
 * cursus.backlog.pending                gauge
 * cursus.backlog.failed                 gauge
 * cursus.backlog.dead                   gauge
 * cursus.backlog.oldest.pending.age     gauge, seconds
 * cursus.backlog.blocked.aggregates     gauge
 * cursus.backlog.blocked.pending        gauge
 * </pre>
 * The tag values come from the application, uncapped: a high-cardinality {@code eventType} gives
 * high-cardinality series.
 */
@ApplicationScoped
public class OutboxMetrics {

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

    // Gauges get their own namespace: Prometheus allows one type per metric name.
    public static final String METRIC_BACKLOG_PENDING = "cursus.backlog.pending";
    public static final String METRIC_BACKLOG_FAILED  = "cursus.backlog.failed";
    public static final String METRIC_BACKLOG_DEAD    = "cursus.backlog.dead";
    public static final String METRIC_BACKLOG_OLDEST_PENDING_AGE = "cursus.backlog.oldest.pending.age";
    public static final String METRIC_BACKLOG_BLOCKED_AGGREGATES = "cursus.backlog.blocked.aggregates";
    public static final String METRIC_BACKLOG_BLOCKED_PENDING = "cursus.backlog.blocked.pending";

    public static final String TAG_EVENT_TYPE     = "event.type";
    public static final String TAG_AGGREGATE_TYPE = "aggregate.type";

    private final MeterRegistry registry;

    private final AtomicLong backlogPending = new AtomicLong(0);
    private final AtomicLong backlogFailed = new AtomicLong(0);
    private final AtomicLong backlogDead = new AtomicLong(0);
    private final AtomicLong oldestPendingAgeSeconds = new AtomicLong(0);
    private final AtomicLong blockedAggregates = new AtomicLong(0);
    private final AtomicLong blockedPending = new AtomicLong(0);

    // The snapshot behind the gauges; null until the first refresh.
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

    public void recordPublished(String eventType, String aggregateType) {
        counter(METRIC_PUBLISHED, "Successfully published outbox events",
                eventType, aggregateType).increment();
    }

    /** @param latency time from the event's creation to its confirmed publish */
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

    public void recordChainReleased(long count) {
        if (count > 0) {
            Counter.builder(METRIC_CHAIN_RELEASED)
                    .description("Claimed outbox events released back to PENDING without a publish attempt "
                            + "(rest of a failed chain, publish budget used up, shutdown)")
                    .register(registry)
                    .increment(count);
        }
    }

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

    /** @param iterations cycles of one scheduled run */
    public void recordDrainIterations(int iterations) {
        DistributionSummary.builder(METRIC_DRAIN_ITERATIONS)
                .description("Number of claim-publish-persist cycles per scheduled outbox run")
                .register(registry)
                .record(iterations);
    }

    public void recordBacklogStats(OutboxBacklogStats stats) {
        latestBacklog = new BacklogMeasurement(stats, Instant.now());
        backlogPending.set(stats.pendingCount());
        backlogFailed.set(stats.failedCount());
        backlogDead.set(stats.deadCount());
        oldestPendingAgeSeconds.set(stats.oldestPendingAgeSeconds());
        blockedAggregates.set(stats.blockedAggregates());
        blockedPending.set(stats.blockedPendingCount());
    }

    public void recordFailed(String eventType, String aggregateType) {
        counter(METRIC_FAILED, "Failed outbox event publish attempts",
                eventType, aggregateType).increment();
    }

    public void recordDead(String eventType, String aggregateType) {
        counter(METRIC_DEAD, "Outbox events that reached DEAD status and require manual intervention",
                eventType, aggregateType).increment();
    }

    public void recordRecovered(long count) {
        if (count > 0) {
            Counter.builder(METRIC_RECOVERED)
                    .description("Outbox events recovered from stale PROCESSING locks")
                    .register(registry)
                    .increment(count);
        }
    }

    public void recordReleased(long count) {
        if (count > 0) {
            Counter.builder(METRIC_RELEASED)
                    .description("Outbox events whose leases were released back to PENDING on shutdown")
                    .register(registry)
                    .increment(count);
        }
    }

    /** The snapshot behind the gauges; empty until the first refresh. */
    public Optional<BacklogMeasurement> latestBacklog() {
        return Optional.ofNullable(latestBacklog);
    }

    private Counter counter(String name, String description, String eventType, String aggregateType) {
        return Counter.builder(name)
                .description(description)
                .tags(Tags.of(
                        TAG_EVENT_TYPE,     sanitize(eventType),
                        TAG_AGGREGATE_TYPE, sanitize(aggregateType)
                ))
                .register(registry);
    }

    // Micrometer rejects null tag values.
    private String sanitize(String value) {
        return value != null ? value : "unknown";
    }
}
