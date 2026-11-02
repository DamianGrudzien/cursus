package io.github.damiangrudzien.cursus.integration.tests;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.service.OutboxService;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;

/** {@code publish()} needs an active transaction, which a plain {@code @Test} method doesn't have. */
@ApplicationScoped
class TransactionalTestPublisher {

    @Inject
    OutboxService outboxService;

    @Transactional
    void publish(OutboxEvent event) {
        outboxService.publish(event);
    }

    /** All events in one transaction, so they become visible to the claim query together. */
    @Transactional
    void publishAll(java.util.List<OutboxEvent> events) {
        events.forEach(outboxService::publish);
    }
}
