package io.github.damiangrudzien.outbox.core.service;

import io.github.damiangrudzien.outbox.core.model.OutboxEvent;
import io.github.damiangrudzien.outbox.core.model.OutboxEventStatus;
import io.github.damiangrudzien.outbox.core.spi.OutboxRepository;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

/**
 * In-memory {@link OutboxRepository} test double. Unlike a real repository it has no
 * claim/lease semantics — {@code findPendingEvents}/{@code findFailedEvents} just filter the
 * in-memory store by status, which is enough to exercise {@code OutboxProcessor}'s
 * orchestration logic in unit tests without a database.
 */
public class OutboxRepositoryMock implements OutboxRepository {

    private final Map<String, OutboxEvent> store = new LinkedHashMap<>();

    public OutboxRepositoryMock() {
    }

    public OutboxRepositoryMock(List<OutboxEvent> seed) {
        seed.forEach(event -> store.put(event.getId(), event));
    }

    public static OutboxEvent pendingEvent(String id) {
        return OutboxEvent.builder()
                .id(id)
                .eventType("OrderCreated")
                .aggregateType("Order")
                .aggregateId(UUID.randomUUID().toString())
                .payload("{\"orderId\":\"%s\",\"status\":\"CREATED\"}".formatted(id))
                .headers(Map.of())
                .createdAt(Instant.now())
                .status(OutboxEventStatus.PENDING)
                .retryCount(0)
                .build();
    }

    public OutboxEvent get(String id) {
        return store.get(id);
    }

    /** Every stored event, in insertion order. */
    public List<OutboxEvent> all() {
        return List.copyOf(store.values());
    }

    @Override
    public void save(OutboxEvent event) {
        store.put(event.getId(), event);
    }

    @Override
    public List<OutboxEvent> findPendingEvents(int batchSize) {
        return store.values().stream()
                .filter(OutboxEvent::isPending)
                .limit(batchSize)
                .collect(Collectors.toCollection(ArrayList::new));
    }

    @Override
    public List<OutboxEvent> findFailedEvents(int batchSize, int maxRetryCount) {
        return store.values().stream()
                .filter(event -> event.isFailed() && event.getRetryCount() < maxRetryCount)
                .limit(batchSize)
                .collect(Collectors.toCollection(ArrayList::new));
    }

    @Override
    public void update(OutboxEvent event) {
        store.put(event.getId(), event);
    }

    @Override
    public int deletePublishedOlderThan(Duration olderThan, int batchSize) {
        return 0;
    }

    @Override
    public int deleteDeadOlderThan(Duration olderThan, int batchSize) {
        return 0;
    }
}
