package io.github.damiangrudzien.cursus.integration.tests;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.service.OutboxService;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;

/**
 * {@code OutboxService.publish()} is {@code @Transactional(MANDATORY)} (see its Javadoc), so
 * every test that needs a real, successful publish (as opposed to
 * {@link OutboxServicePublishTransactionIT}, which specifically tests the no-transaction failure
 * case) needs an active transaction to call it from — a plain {@code @Test} method has none.
 */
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
