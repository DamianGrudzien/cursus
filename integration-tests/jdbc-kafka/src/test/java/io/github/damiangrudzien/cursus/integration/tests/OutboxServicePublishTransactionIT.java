package io.github.damiangrudzien.cursus.integration.tests;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.service.OutboxService;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import jakarta.transaction.TransactionRequiredException;
import jakarta.transaction.TransactionalException;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * {@code OutboxService.publish()} must never run its own transaction. Only observable in a real
 * container: a plain unit test would bypass the interceptor.
 */
@QuarkusTest
public class OutboxServicePublishTransactionIT {

    @Inject
    private OutboxService outboxService;

    /**
     * Narayana wraps the {@link TransactionRequiredException} the JTA spec describes in a
     * {@link TransactionalException}.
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
