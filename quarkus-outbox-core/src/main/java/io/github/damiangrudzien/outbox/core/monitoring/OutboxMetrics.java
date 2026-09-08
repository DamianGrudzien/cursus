package io.github.damiangrudzien.outbox.core.monitoring;

import io.github.damiangrudzien.outbox.core.model.OutboxEvent;
import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import lombok.extern.slf4j.Slf4j;

/**
 * CDI bean wrapping the outbox library's Micrometer counters, injected and called by
 * {@code OutboxProcessor} at each publish outcome (published/failed/dead) and at each
 * stale-lock recovery/release. Requires a {@link MeterRegistry} bean to be available, as
 * provided by the {@code quarkus-micrometer} extension.
 *
 * <h2>Exposed metrics</h2>
 * <pre>
 * outbox.events.published        — counter, tags: eventType, aggregateType
 * outbox.events.failed           — counter, tags: eventType, aggregateType
 * outbox.events.dead             — counter, tags: eventType, aggregateType
 * outbox.events.recovered        — counter (stale lock recoveries per cycle)
 * outbox.publish.duration        — use @Timed on publisher if needed (future)
 * </pre>
 *
 * <h2>Prometheus scrape example</h2>
 * <pre>
 * outbox_events_dead_total{eventType="OrderCreated",aggregateType="Order"} 3.0
 * outbox_events_published_total{eventType="OrderCreated",aggregateType="Order"} 1042.0
 * outbox_events_failed_total{eventType="PaymentFailed",aggregateType="Payment"} 7.0
 * outbox_events_recovered_total 2.0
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
@Slf4j
@ApplicationScoped
public class OutboxMetrics {

    // Metric names
    public static final String METRIC_PUBLISHED  = "outbox.events.published";
    public static final String METRIC_FAILED     = "outbox.events.failed";
    public static final String METRIC_DEAD       = "outbox.events.dead";
    public static final String METRIC_RECOVERED  = "outbox.events.recovered";
    public static final String METRIC_RELEASED  = "outbox.events.released";

    // Tag names
    public static final String TAG_EVENT_TYPE    = "eventType";
    public static final String TAG_AGGREGATE_TYPE = "aggregateType";

    private final MeterRegistry registry;

    @Inject
    public OutboxMetrics(MeterRegistry registry) {
        this.registry = registry;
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
     * that reaches {@code outbox.retry.max-attempts} and transitions to {@code DEAD}, as one of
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
