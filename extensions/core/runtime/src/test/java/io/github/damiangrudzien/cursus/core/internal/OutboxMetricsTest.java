package io.github.damiangrudzien.cursus.core.internal;

import io.micrometer.core.instrument.Counter;
import io.micrometer.core.instrument.MeterRegistry;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.DisplayName;
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Unit tests for {@link OutboxMetrics}.
 * Uses an in-memory {@link SimpleMeterRegistry} — no Quarkus context needed.
 */
class OutboxMetricsTest {

    private MeterRegistry registry;
    private OutboxMetrics metrics;

    @BeforeEach
    void setUp() {
        registry = new SimpleMeterRegistry();
        metrics = new OutboxMetrics(registry);
    }

    @Nested
    @DisplayName("recordBacklogStats()")
    class RecordBacklogStats {

        @Test
        @DisplayName("sets every cursus.backlog.* gauge, including the blocked-aggregate ones")
        void setsAllGauges() {
            metrics.recordBacklogStats(new io.github.damiangrudzien.cursus.core.spi.OutboxBacklogStats(
                    10, 2, 1, 42, 3, 7));

            assertThat(gauge(OutboxMetrics.METRIC_BACKLOG_PENDING)).isEqualTo(10.0);
            assertThat(gauge(OutboxMetrics.METRIC_BACKLOG_FAILED)).isEqualTo(2.0);
            assertThat(gauge(OutboxMetrics.METRIC_BACKLOG_DEAD)).isEqualTo(1.0);
            assertThat(gauge(OutboxMetrics.METRIC_BACKLOG_OLDEST_PENDING_AGE)).isEqualTo(42.0);
            assertThat(gauge(OutboxMetrics.METRIC_BACKLOG_BLOCKED_AGGREGATES)).isEqualTo(3.0);
            assertThat(gauge(OutboxMetrics.METRIC_BACKLOG_BLOCKED_PENDING)).isEqualTo(7.0);
        }

        @Test
        @DisplayName("keeps the snapshot for the health check, empty before the first refresh")
        void keepsTheLatestSnapshot() {
            assertThat(metrics.latestBacklog()).isEmpty();

            metrics.recordBacklogStats(new io.github.damiangrudzien.cursus.core.spi.OutboxBacklogStats(10, 2, 1, 42));

            assertThat(metrics.latestBacklog()).hasValueSatisfying(latest -> {
                assertThat(latest.stats().deadCount()).isEqualTo(1);
                assertThat(latest.measuredAt()).isNotNull();
            });
        }

        @Test
        @DisplayName("the 4-argument stats constructor reports zero blocked aggregates")
        void fourArgumentConstructorReportsZeroBlocked() {
            metrics.recordBacklogStats(new io.github.damiangrudzien.cursus.core.spi.OutboxBacklogStats(10, 2, 1, 42));

            assertThat(gauge(OutboxMetrics.METRIC_BACKLOG_BLOCKED_AGGREGATES)).isZero();
            assertThat(gauge(OutboxMetrics.METRIC_BACKLOG_BLOCKED_PENDING)).isZero();
        }

        private double gauge(String name) {
            return registry.get(name).gauge().value();
        }
    }

    @Nested
    @DisplayName("recordPublished()")
    class RecordPublished {

        @Test
        @DisplayName("increments cursus.events.published counter")
        void incrementsCounter() {
            metrics.recordPublished("OrderCreated", "Order");
            assertCounter(OutboxMetrics.METRIC_PUBLISHED, "OrderCreated", "Order", 1.0);
        }

        @Test
        @DisplayName("accumulates across multiple calls")
        void accumulates() {
            metrics.recordPublished("OrderCreated", "Order");
            metrics.recordPublished("OrderCreated", "Order");
            metrics.recordPublished("OrderCreated", "Order");
            assertCounter(OutboxMetrics.METRIC_PUBLISHED, "OrderCreated", "Order", 3.0);
        }

        @Test
        @DisplayName("separate counters per eventType")
        void separateCountersPerEventType() {
            metrics.recordPublished("OrderCreated", "Order");
            metrics.recordPublished("PaymentProcessed", "Payment");

            assertCounter(OutboxMetrics.METRIC_PUBLISHED, "OrderCreated", "Order", 1.0);
            assertCounter(OutboxMetrics.METRIC_PUBLISHED, "PaymentProcessed", "Payment", 1.0);
        }
    }

    @Nested
    @DisplayName("recordFailed()")
    class RecordFailed {

        @Test
        @DisplayName("increments cursus.events.failed counter")
        void incrementsCounter() {
            metrics.recordFailed("OrderCreated", "Order");
            assertCounter(OutboxMetrics.METRIC_FAILED, "OrderCreated", "Order", 1.0);
        }
    }

    @Nested
    @DisplayName("recordDead()")
    class RecordDead {

        @Test
        @DisplayName("increments cursus.events.dead counter")
        void incrementsCounter() {
            metrics.recordDead("OrderCreated", "Order");
            assertCounter(OutboxMetrics.METRIC_DEAD, "OrderCreated", "Order", 1.0);
        }

        @Test
        @DisplayName("each DEAD event increments independently")
        void multipleDeadEvents() {
            metrics.recordDead("OrderCreated", "Order");
            metrics.recordDead("OrderCreated", "Order");
            assertCounter(OutboxMetrics.METRIC_DEAD, "OrderCreated", "Order", 2.0);
        }
    }

    @Nested
    @DisplayName("recordRecovered()")
    class RecordRecovered {

        @Test
        @DisplayName("increments cursus.events.recovered by count")
        void incrementsByCount() {
            metrics.recordRecovered(5);
            Counter counter = registry.find(OutboxMetrics.METRIC_RECOVERED).counter();
            assertThat(counter).isNotNull();
            assertThat(counter.count()).isEqualTo(5.0);
        }

        @Test
        @DisplayName("does not create counter when count is 0")
        void zeroCountDoesNotCreateCounter() {
            metrics.recordRecovered(0);
            Counter counter = registry.find(OutboxMetrics.METRIC_RECOVERED).counter();
            // Counter was never registered — no-op
            assertThat(counter).isNull();
        }
    }

    @Nested
    @DisplayName("null safety")
    class NullSafety {

        @Test
        @DisplayName("null eventType is sanitized to 'unknown'")
        void nullEventType() {
            metrics.recordDead(null, "Order");
            Counter counter = registry
                    .find(OutboxMetrics.METRIC_DEAD)
                    .tag(OutboxMetrics.TAG_EVENT_TYPE, "unknown")
                    .counter();
            assertThat(counter).isNotNull();
            assertThat(counter.count()).isEqualTo(1.0);
        }

        @Test
        @DisplayName("null aggregateType is sanitized to 'unknown'")
        void nullAggregateType() {
            metrics.recordPublished("OrderCreated", null);
            Counter counter = registry
                    .find(OutboxMetrics.METRIC_PUBLISHED)
                    .tag(OutboxMetrics.TAG_AGGREGATE_TYPE, "unknown")
                    .counter();
            assertThat(counter).isNotNull();
            assertThat(counter.count()).isEqualTo(1.0);
        }
    }

    // -------------------------------------------------------------------------
    // Helper
    // -------------------------------------------------------------------------

    private void assertCounter(String metricName, String eventType,
                                String aggregateType, double expectedCount) {
        Counter counter = registry
                .find(metricName)
                .tag(OutboxMetrics.TAG_EVENT_TYPE, eventType)
                .tag(OutboxMetrics.TAG_AGGREGATE_TYPE, aggregateType)
                .counter();

        assertThat(counter)
                .as("Counter '%s' with tags eventType=%s, aggregateType=%s should exist",
                        metricName, eventType, aggregateType)
                .isNotNull();
        assertThat(counter.count()).isEqualTo(expectedCount);
    }
}
