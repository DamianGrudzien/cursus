package io.github.damiangrudzien.outbox.integration.tests;

import io.agroal.api.AgroalDataSource;
import io.github.damiangrudzien.outbox.core.model.OutboxEvent;
import io.github.damiangrudzien.outbox.core.service.OutboxService;
import io.quarkus.narayana.jta.runtime.TransactionConfiguration;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * A transaction that outlives its timeout is rolled back by Narayana's reaper thread, but stays
 * associated with the application thread, so {@code OutboxService.publish()}'s
 * {@code @Transactional(MANDATORY)} check still sees "a transaction". The outbox row must not be
 * written outside of it (e.g. on a fresh auto-commit connection) — that would commit the event
 * while the business write it belongs to is lost.
 * <p>
 * Agroal guarantees this today ({@code getConnection()} fails fast once the transaction is rolled
 * back, and a rollback closes every wrapper enlisted in it); the test pins that behaviour, since
 * {@code JdbcOutboxRepository.save()} depends on it.
 */
@QuarkusTest
public class OutboxServiceTimedOutTransactionIT {

    @Inject
    SlowBusinessTransaction slowTransaction;

    @Inject
    AgroalDataSource dataSource;

    @Test
    void givenTransactionRolledBackByTimeout_whenPublishIsCalled_thenNoOutboxRowIsCommitted() throws SQLException {
        OutboxEvent event = OutboxEvent.builder()
                .eventType("TimedOut")
                .aggregateType("TimeoutAggregate")
                .aggregateId("1")
                .payload("{}")
                .build();

        // publish() itself fails (OutboxPersistenceException: Agroal fails fast on a rolled-back
        // transaction); the interceptor then surfaces the commit's RollbackException instead.
        assertThrows(RuntimeException.class, () -> slowTransaction.publishAfterTimeout(event));

        assertEquals(0, countRows(event.getId()), "outbox row committed outside the timed-out transaction");
    }

    private long countRows(String id) throws SQLException {
        try (Connection c = dataSource.getConnection();
             PreparedStatement ps = c.prepareStatement("SELECT count(*) FROM outbox_events WHERE id = ?")) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }

    @ApplicationScoped
    static class SlowBusinessTransaction {

        @Inject
        OutboxService outboxService;

        @Transactional
        @TransactionConfiguration(timeout = 1)
        void publishAfterTimeout(OutboxEvent event) {
            try {
                Thread.sleep(2_500);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
            }
            outboxService.publish(event);
        }
    }
}
