package io.github.damiangrudzien.cursus.rabbitmq.it.tests;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.model.OutboxEventStatus;
import io.github.damiangrudzien.cursus.core.service.OutboxService;
import io.github.damiangrudzien.cursus.core.spi.OutboxAdministration;
import io.quarkus.narayana.jta.QuarkusTransaction;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.util.Map;
import java.util.UUID;

import static org.awaitility.Awaitility.await;

/**
 * With {@code mandatory} (the default), an event no queue is bound for fails its attempt - it is
 * not marked PUBLISHED while the broker dropped the message.
 */
@QuarkusTest
@QuarkusTestResource(QuarkusTestResRabbitmq.class)
class UnroutableEventIT {

    @Inject
    OutboxService outboxService;

    @Inject
    OutboxAdministration administration;

    @Test
    void givenNoQueueBoundForTheRoutingKey_whenPublished_thenTheEventFailsAsUnroutable() {
        String id = UUID.randomUUID().toString();
        QuarkusTransaction.requiringNew().run(() -> outboxService.publish(OutboxEvent.builder()
                .id(id).eventType("Unbound-" + id).aggregateType("Order").aggregateId(id)
                .payload("{}").headers(Map.of()).build()));

        await().atMost(Duration.ofSeconds(30)).until(() -> administration.findByStatus(OutboxEventStatus.FAILED, 0, 100)
                .stream().anyMatch(e -> e.getId().equals(id) && e.getLastError() != null
                        && e.getLastError().contains("unroutable")));
    }
}
