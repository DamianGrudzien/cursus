package io.github.damiangrudzien.cursus.core.service;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.model.OutboxEventStatus;
import io.github.damiangrudzien.cursus.core.spi.OutboxRepository;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;

/**
 * In-memory {@link OutboxRepository} test double. It stores and hands out copies, like a database,
 * so a test sees only what was persisted; a claim stores its events PROCESSING. No leases.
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
        store.put(event.getId(), copy(event, event.getStatus()));
    }

    @Override
    public List<OutboxEvent> findPendingEvents(int batchSize) {
        return claim(pending().stream().limit(batchSize).toList());
    }

    @Override
    public List<OutboxEvent> findFailedEvents(int batchSize, int maxRetryCount) {
        return claim(store.values().stream()
                .filter(event -> event.isFailed() && event.getRetryCount() < maxRetryCount)
                .limit(batchSize)
                .toList());
    }

    @Override
    public void update(OutboxEvent event) {
        store.put(event.getId(), copy(event, event.getStatus()));
    }

    /** The stored PENDING events, in insertion order, without claiming them. */
    protected List<OutboxEvent> pending() {
        return store.values().stream().filter(OutboxEvent::isPending).toList();
    }

    /** Claims stored events: stores them PROCESSING and returns copies, as a real claim does. */
    protected List<OutboxEvent> claim(List<OutboxEvent> events) {
        List<OutboxEvent> claimed = new ArrayList<>(events.size());
        for (OutboxEvent event : events) {
            OutboxEvent processing = copy(event, OutboxEventStatus.PROCESSING);
            store.put(event.getId(), processing);
            claimed.add(copy(processing, OutboxEventStatus.PROCESSING));
        }
        return claimed;
    }

    private static OutboxEvent copy(OutboxEvent event, OutboxEventStatus status) {
        return OutboxEvent.builder()
                .id(event.getId())
                .eventType(event.getEventType())
                .aggregateType(event.getAggregateType())
                .aggregateId(event.getAggregateId())
                .payload(event.getPayload())
                .headers(event.getHeaders())
                .createdAt(event.getCreatedAt())
                .publishedAt(event.getPublishedAt())
                .status(status)
                .retryCount(event.getRetryCount())
                .lastError(event.getLastError())
                .nextRetryAt(event.getNextRetryAt())
                .build();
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
