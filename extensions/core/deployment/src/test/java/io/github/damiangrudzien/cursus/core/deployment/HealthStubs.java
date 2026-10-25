package io.github.damiangrudzien.cursus.core.deployment;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.spi.OutboxBacklogStats;
import io.github.damiangrudzien.cursus.core.spi.OutboxEventPublisher;
import io.github.damiangrudzien.cursus.core.spi.OutboxRepository;
import io.github.damiangrudzien.cursus.core.spi.OutboxStatsProvider;
import jakarta.enterprise.context.ApplicationScoped;

import java.time.Duration;
import java.util.List;

/** Storage and publisher stubs for the health check tests; the storage reports a fixed backlog. */
final class HealthStubs {

    private HealthStubs() {
    }

    /** Retries {@code assertion} until it passes: the first stats refresh comes shortly after startup. */
    static void awaitReadiness(Runnable assertion) {
        long deadline = System.nanoTime() + Duration.ofSeconds(10).toNanos();
        while (true) {
            try {
                assertion.run();
                return;
            } catch (AssertionError e) {
                if (System.nanoTime() > deadline) {
                    throw e;
                }
                try {
                    Thread.sleep(100);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw e;
                }
            }
        }
    }

    @ApplicationScoped
    public static class StatsRepository implements OutboxRepository, OutboxStatsProvider {
        @Override public void save(OutboxEvent event) { }
        @Override public List<OutboxEvent> findPendingEvents(int batchSize) { return List.of(); }
        @Override public List<OutboxEvent> findFailedEvents(int batchSize, int maxRetryCount) { return List.of(); }
        @Override public void update(OutboxEvent event) { }
        @Override public int deletePublishedOlderThan(Duration olderThan, int batchSize) { return 0; }
        @Override public int deleteDeadOlderThan(Duration olderThan, int batchSize) { return 0; }

        @Override
        public OutboxBacklogStats currentBacklogStats() {
            return new OutboxBacklogStats(5, 1, 3, 42);
        }
    }

    @ApplicationScoped
    public static class Publisher implements OutboxEventPublisher {
        @Override public void publish(OutboxEvent event) { }
    }
}
