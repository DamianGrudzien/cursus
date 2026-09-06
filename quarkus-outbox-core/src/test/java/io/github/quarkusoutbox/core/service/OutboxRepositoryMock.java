package io.github.quarkusoutbox.core.service;

import io.github.quarkusoutbox.core.model.OutboxEvent;
import io.github.quarkusoutbox.core.model.OutboxEventStatus;
import io.github.quarkusoutbox.core.spi.OutboxRepository;

import javax.annotation.PostConstruct;
import javax.annotation.PreDestroy;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;

public class OutboxRepositoryMock implements OutboxRepository {

    List<OutboxEvent> events = new ArrayList<>();

    public OutboxRepositoryMock() {
        events.add(getFakeEventWithName("A"));
        events.add(getFakeEventWithName("B"));
        events.add(getFakeEventWithName("C"));
        events.add(getFakeEventWithName("D"));
        events.add(getFakeEventWithName("E"));
        events.add(getFakeEventWithName("F"));
        events.add(getFakeEventWithName("G"));
        events.add(getFakeEventWithName("H"));
        events.add(getFakeEventWithName("I"));
    }

    @Override
    public void save(OutboxEvent event) {

    }

    @Override
    public List<OutboxEvent> findPendingEvents(int batchSize) {
        return events;
    }

    private OutboxEvent getFakeEventWithName(String id) {
        return OutboxEvent.builder()
                .id(id)
                .eventType("OrderCreated")
                .aggregateType("Order")
                .aggregateId(UUID.randomUUID().toString())
                .payload("{\"orderId\":\"%d\",\"status\":\"CREATED\",\"amount\":%.2f}".formatted(1, 1 * 10.0))
                .headers(Map.of())
                .createdAt(Instant.now())
                .publishedAt(null)
                .status(OutboxEventStatus.PENDING)
                .retryCount(0)
                .lastError(null).build();
    }

    @Override
    public List<OutboxEvent> findFailedEvents(int batchSize, int maxRetryCount) {
        return List.of();
    }

    @Override
    public void update(OutboxEvent event) {
        boolean contains = events.contains(event);
        if (contains) {
            events.remove(event);
            events.add(event);
        } else {
            events.add(event);
        }
    }

    @Override
    public int deletePublishedOlderThan(int olderThanDays) {
        return 0;
    }

    @Override
    public int deleteDeadOlderThan(int olderThanDays) {
        return 0;
    }
}
