package io.github.quarkusoutbox.core.monitoring;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.Tags;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import lombok.extern.slf4j.Slf4j;

/**
 * Micrometer metrics for the outbox library.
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
     * Increments the published counter for the given event type/aggregate.
     */
    public void recordPublished(String eventType, String aggregateType) {
        counter(METRIC_PUBLISHED, "Successfully published outbox events",
                eventType, aggregateType).increment();
    }

    /**
     * Increments the failed counter (a publish attempt failed, event will be retried).
     */
    public void recordFailed(String eventType, String aggregateType) {
        counter(METRIC_FAILED, "Failed outbox event publish attempts",
                eventType, aggregateType).increment();
    }

    /**
     * Increments the dead counter (event exceeded max retries — action required).
     */
    public void recordDead(String eventType, String aggregateType) {
        counter(METRIC_DEAD, "Outbox events that reached DEAD status and require manual intervention",
                eventType, aggregateType).increment();
    }

    /**
     * Increments the recovered counter by the number of stale locks that were reset.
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
     * Increments the released counter by the number of stale locks that were reset.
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
