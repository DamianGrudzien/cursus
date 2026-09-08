package io.github.damiangrudzien.outbox.core.monitoring;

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
    @DisplayName("recordPublished()")
    class RecordPublished {

        @Test
        @DisplayName("increments outbox.events.published counter")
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
        @DisplayName("increments outbox.events.failed counter")
        void incrementsCounter() {
            metrics.recordFailed("OrderCreated", "Order");
            assertCounter(OutboxMetrics.METRIC_FAILED, "OrderCreated", "Order", 1.0);
        }
    }

    @Nested
    @DisplayName("recordDead()")
    class RecordDead {

        @Test
        @DisplayName("increments outbox.events.dead counter")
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
        @DisplayName("increments outbox.events.recovered by count")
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
