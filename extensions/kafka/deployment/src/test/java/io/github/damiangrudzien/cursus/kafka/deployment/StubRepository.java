package io.github.damiangrudzien.cursus.kafka.deployment;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.spi.OutboxRepository;
import jakarta.enterprise.context.ApplicationScoped;

import java.time.Duration;
import java.util.List;

/** No storage module here; the app needs a repository to start. */
@ApplicationScoped
public class StubRepository implements OutboxRepository {
    @Override public void save(OutboxEvent event) { }
    @Override public List<OutboxEvent> findPendingEvents(int batchSize) { return List.of(); }
    @Override public List<OutboxEvent> findFailedEvents(int batchSize, int maxRetryCount) { return List.of(); }
    @Override public void update(OutboxEvent event) { }
    @Override public int deletePublishedOlderThan(Duration olderThan, int batchSize) { return 0; }
    @Override public int deleteDeadOlderThan(Duration olderThan, int batchSize) { return 0; }
}
