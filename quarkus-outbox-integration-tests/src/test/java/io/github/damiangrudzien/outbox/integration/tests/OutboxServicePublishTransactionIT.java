package io.github.damiangrudzien.outbox.integration.tests;

import io.github.damiangrudzien.outbox.core.model.OutboxEvent;
import io.github.damiangrudzien.outbox.core.service.OutboxService;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import jakarta.transaction.TransactionRequiredException;
import jakarta.transaction.TransactionalException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * {@code OutboxService.publish()} is {@code @Transactional(MANDATORY)} by design (see its
 * javadoc), so it must never run its own transaction. This is only
 * observable with a real CDI/JTA container behind it — a plain unit test constructing
 * {@code OutboxService} directly would bypass the interceptor entirely — which is why this
 * lives here rather than in {@code quarkus-outbox-core}'s plain JUnit tests.
 */
@QuarkusTest
public class OutboxServicePublishTransactionIT {

    @Inject
    private OutboxService outboxService;

    /**
     * Quarkus's Narayana {@code @Transactional} interceptor does not throw the bare
     * {@link TransactionRequiredException} the JTA spec describes for {@code MANDATORY} —
     * it wraps it in a {@link TransactionalException}, with the {@code TransactionRequiredException}
     * only reachable via {@link TransactionalException#getCause()}.
     */
    @Test
    void givenNoActiveTransaction_whenPublishIsCalled_thenTransactionalExceptionWrappingTransactionRequiredIsThrown() {
        OutboxEvent event = OutboxEvent.builder()
                .eventType("TestEvent")
                .aggregateType("TestAggregate")
                .aggregateId("1")
                .payload("{}")
                .build();

        TransactionalException thrown = assertThrows(TransactionalException.class, () -> outboxService.publish(event));
        assertInstanceOf(TransactionRequiredException.class, thrown.getCause());
    }
}
