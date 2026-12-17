package io.github.damiangrudzien.cursus.mysql;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.model.OutboxEventStatus;
import io.github.damiangrudzien.cursus.jdbc.JdbcOutboxRepository;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import io.quarkus.test.junit.QuarkusTestProfile;
import io.quarkus.test.junit.TestProfile;
import jakarta.inject.Inject;
import io.agroal.api.AgroalDataSource;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.List;
import java.util.Map;

/**
 * The {@code quarkus.cursus.ordering.dead-blocks-aggregate=false} variants of the portable claim
 * and statistics queries, which only MySQL/MariaDB run.
 */
@QuarkusTest
@TestProfile(MySqlDeadAllowsIT.DeadAllows.class)
@QuarkusTestResource(QuarkusTestResMySQL.class)
class MySqlDeadAllowsIT {

    public static class DeadAllows implements QuarkusTestProfile {
        @Override
        public Map<String, String> getConfigOverrides() {
            return Map.of("quarkus.cursus.ordering.dead-blocks-aggregate", "false");
        }
    }

    @Inject
    JdbcOutboxRepository repository;

    @Inject
    ClaimHelper claims;

    @Inject
    AgroalDataSource dataSource;

    @AfterEach
    void truncate() throws SQLException {
        try (Connection connection = dataSource.getConnection();
             Statement stmt = connection.createStatement()) {
            stmt.execute("TRUNCATE TABLE outbox_events");
        }
    }

    /** A DEAD event blocks neither the PENDING nor the FAILED events of its aggregate; a FAILED one still does. */
    @Test
    void deadEventDoesNotBlockItsAggregate_failedEventStillDoes() {
        Instant base = Instant.now().minusSeconds(60);
        OutboxEvent deadD = event("D1", "agg-d", base);
        OutboxEvent deadX = event("X1", "agg-x", base);
        OutboxEvent failedX = event("X2", "agg-x", base.plusSeconds(1));
        for (OutboxEvent event : List.of(deadD, event("D2", "agg-d", base.plusSeconds(1)), deadX, failedX,
                event("X3", "agg-x", base.plusSeconds(2)))) {
            repository.save(event);
        }
        for (OutboxEvent event : List.of(deadD, deadX)) {
            event.markFailed("boom", Duration.ZERO);
            event.markDead();
            repository.update(event);
        }
        failedX.markFailed("boom", Duration.ZERO);
        repository.update(failedX);

        Assertions.assertEquals(List.of("D2"), claims.claimChains(10, 10).stream().map(OutboxEvent::getId).toList());
        var stats = repository.currentBacklogStats();
        Assertions.assertEquals(1, stats.blockedAggregates(), "only agg-x, behind its FAILED event");
        Assertions.assertEquals(1, stats.blockedPendingCount());
        Assertions.assertEquals(List.of("X2"),
                claims.claimFailed(10, Integer.MAX_VALUE).stream().map(OutboxEvent::getId).toList());
    }

    private static OutboxEvent event(String id, String aggregateId, Instant createdAt) {
        return OutboxEvent.builder()
                .id(id)
                .eventType("OrderCreated")
                .aggregateType("Order")
                .aggregateId(aggregateId)
                .payload("{}")
                .headers(Map.of())
                .createdAt(createdAt.truncatedTo(ChronoUnit.MILLIS))
                .status(OutboxEventStatus.PENDING)
                .retryCount(0)
                .build();
    }
}
