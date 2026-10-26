package io.github.damiangrudzien.cursus.mysql;

import io.agroal.api.AgroalDataSource;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.model.OutboxEventStatus;
import io.github.damiangrudzien.cursus.jdbc.JdbcOutboxRepository;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.Test;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.UUID;

/**
 * {@code JdbcOutboxRepository} on MySQL 8.4 — or MariaDB 11.4 when run from
 * {@code cursus-mariadb-it} (see {@link QuarkusTestResMySQL}) — which takes the portable claim queries (PostgreSQL
 * has its own, see {@code OutboxSql}) and the MySQL branches of auto-create. Mirrors the
 * PostgreSQL {@code JdbcOutboxRepositoryTestIT} where the behaviour must be identical.
 */
@QuarkusTest
@QuarkusTestResource(QuarkusTestResMySQL.class)
class MySqlJdbcOutboxRepositoryIT {

    private static final Calendar UTC = Calendar.getInstance(TimeZone.getTimeZone("UTC"));

    @Inject
    JdbcOutboxRepository repository;

    @Inject
    ClaimHelper claims;

    @Inject
    AgroalDataSource dataSource;

    @AfterEach
    void truncate() throws SQLException {
        execute("TRUNCATE TABLE outbox_events");
    }

    // -------------------------------------------------------------------------
    // Schema (auto-create)
    // -------------------------------------------------------------------------

    @Test
    void autoCreatedTable_usesDatetimeColumnsAutoIncrementSeqAndTheClaimIndexes() throws SQLException {
        Map<String, String> types = columnTypes();
        for (String column : List.of("created_at", "published_at", "locked_until", "next_retry_at")) {
            Assertions.assertEquals("datetime(3)", types.get(column), column);
        }
        // Same as the Flyway script: TEXT would cap payloads at 64 KB on MySQL/MariaDB.
        Assertions.assertEquals("mediumtext", types.get("payload"));
        // "bigint" on MySQL 8, "bigint(20)" on MariaDB (display width still reported there).
        Assertions.assertTrue(types.get("seq").startsWith("bigint"), types.get("seq"));
        Assertions.assertEquals("auto_increment", scalar(
                "SELECT extra FROM information_schema.columns WHERE table_schema = DATABASE() "
                        + "AND table_name = 'outbox_events' AND column_name = 'seq'"));

        List<String> indexes = indexNames();
        Assertions.assertTrue(indexes.contains("idx_outbox_status_created"), indexes.toString());
        Assertions.assertTrue(indexes.contains("idx_outbox_aggregate_seq"), indexes.toString());
        Assertions.assertTrue(indexes.contains("idx_outbox_status_next_retry_at"), indexes.toString());
        Assertions.assertTrue(indexes.contains("idx_outbox_status_locked_until"), indexes.toString());
        Assertions.assertFalse(indexes.contains("idx_outbox_aggregate_status"), indexes.toString());
    }

    // -------------------------------------------------------------------------
    // Claiming
    // -------------------------------------------------------------------------

    @Test
    void claim_takesOnlyTheEarliestEventPerAggregate_inInsertionOrderNotCreatedAtOrder() {
        String aggregateId = UUID.randomUUID().toString();
        Instant now = Instant.now();
        // Order is insertion order, not createdAt: the first-inserted event carries the latest createdAt (skewed clock).
        repository.save(event("W2-1", aggregateId, now.plusSeconds(300)));
        repository.save(event("W2-2", aggregateId, now.minusSeconds(300)));

        List<String> claimed = ids(claims.claimPending(10));

        Assertions.assertEquals(List.of("W2-1"), claimed);
    }

    @Test
    void chainClaim_takesAContiguousPrefixUnderOneLease() throws SQLException {
        String aggregateId = UUID.randomUUID().toString();
        seed(aggregateId, "C", 5);

        List<String> claimed = ids(claims.claimChains(10, 3));

        Assertions.assertEquals(List.of("C1", "C2", "C3"), claimed);
        Assertions.assertEquals("1", scalar("SELECT COUNT(DISTINCT locked_until) FROM outbox_events WHERE status = 'PROCESSING'"));
        Assertions.assertEquals("PENDING", status("C4"));
    }

    /**
     * A row in the middle of a chain locked by someone else: SKIP LOCKED skips it (on MySQL
     * possibly more, through next-key locks), and the prefix check must stop the chain before it.
     */
    @Test
    void chainClaim_stopsBeforeARowLockedByAnotherTransaction() throws SQLException {
        String aggregateId = UUID.randomUUID().toString();
        seed(aggregateId, "G", 5);

        try (Connection other = dataSource.getConnection()) {
            other.setAutoCommit(false);
            try (Statement stmt = other.createStatement()) {
                stmt.executeQuery("SELECT id FROM outbox_events WHERE id = 'G3' FOR UPDATE").close();
            }

            List<String> claimed = ids(claims.claimChains(10, 10));

            Assertions.assertEquals(List.of("G1", "G2"), claimed);
            other.rollback();
        }
    }

    @Test
    void chainClaim_skipsAnAggregateWhoseHeadIsLockedElsewhere() throws SQLException {
        String aggregateId = UUID.randomUUID().toString();
        seed(aggregateId, "L", 3);

        try (Connection other = dataSource.getConnection()) {
            other.setAutoCommit(false);
            try (Statement stmt = other.createStatement()) {
                stmt.executeQuery("SELECT id FROM outbox_events WHERE id = 'L1' FOR UPDATE").close();
            }

            List<String> claimed = ids(claims.claimChains(10, 10));

            Assertions.assertTrue(claimed.isEmpty(), claimed.toString());
            other.rollback();
        }
    }

    @Test
    void failedEvent_blocksItsAggregateAndIsReclaimedByTheFailedQuery() {
        String aggregateId = UUID.randomUUID().toString();
        OutboxEvent first = event("F1", aggregateId, Instant.now());
        repository.save(first);
        repository.save(event("F2", aggregateId, Instant.now()));
        first.markFailed("boom", Duration.ZERO);
        repository.update(first);

        Assertions.assertTrue(claims.claimChains(10, 10).isEmpty());
        var stats = repository.currentBacklogStats();
        Assertions.assertEquals(1, stats.blockedAggregates());
        Assertions.assertEquals(1, stats.blockedPendingCount());
        Assertions.assertEquals(List.of("F1"), ids(claims.claimFailed(10, 5)));
    }

    @Test
    void updateAll_skipsARowLeasedByAnotherInstance() throws SQLException {
        String aggregateA = UUID.randomUUID().toString();
        String aggregateB = UUID.randomUUID().toString();
        repository.save(event("U1", aggregateA, Instant.now()));
        repository.save(event("U2", aggregateB, Instant.now()));
        List<OutboxEvent> claimed = claims.claimPending(10);
        execute("UPDATE outbox_events SET locked_by = 'another-instance' WHERE id = 'U2'");

        claimed.forEach(OutboxEvent::markPublished);
        repository.updateAll(claimed);

        Assertions.assertEquals("PUBLISHED", status("U1"));
        Assertions.assertEquals("PROCESSING", status("U2"));
    }

    /** MySQL: lease comparisons are UTC-consistent with DATETIME(3) columns. */
    @Test
    void recoverStaleLocks_resetsOnlyExpiredLeases() throws SQLException {
        repository.save(event("S1", UUID.randomUUID().toString(), Instant.now()));
        repository.save(event("S2", UUID.randomUUID().toString(), Instant.now()));
        claims.claimPending(10);
        try (Connection connection = dataSource.getConnection();
             PreparedStatement ps = connection.prepareStatement("UPDATE outbox_events SET locked_until = ? WHERE id = 'S1'")) {
            ps.setTimestamp(1, Timestamp.from(Instant.now().minusSeconds(60)), UTC);
            ps.executeUpdate();
        }

        Assertions.assertEquals(1L, repository.recoverStaleLocks());
        Assertions.assertEquals("PENDING", status("S1"));
        Assertions.assertEquals("PROCESSING", status("S2"));
    }

    /**
     * The scenario that made PostgreSQL's correlated claim queries quadratic (see OutboxSql's
     * "PostgreSQL claim queries" comment): statistics taken on an almost-empty table, then a
     * sudden backlog of 30k PENDING/FAILED rows. MySQL keeps the portable queries, so this pins
     * down how they behave there. Generous bound — it catches a pathological plan, not a slow CI.
     */
    @Test
    void claimsStayFastOnASuddenBacklogWithStaleStatistics() throws SQLException {
        execute("INSERT INTO outbox_events (id, event_type, aggregate_type, aggregate_id, payload, status, created_at) "
                + "VALUES ('hist-1', 'E', 'A', 'hist-1', '{}', 'PUBLISHED', NOW(3))");
        execute("ANALYZE TABLE outbox_events");
        try (Connection connection = dataSource.getConnection();
             Statement stmt = connection.createStatement()) {
            stmt.execute(QuarkusTestResMySQL.mariaDb()
                    ? "SET SESSION max_recursive_iterations = 100000"
                    : "SET SESSION cte_max_recursion_depth = 100000");
            stmt.execute("INSERT INTO outbox_events (id, event_type, aggregate_type, aggregate_id, payload, status, "
                    + "retry_count, created_at, next_retry_at) "
                    + "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 30000) "
                    + "SELECT CONCAT('o-', i), 'E', 'A', CONCAT('ord-', CEIL(i / 3)), '{}', "
                    + "IF(MOD(i, 3) = 1 AND i <= 16800, 'FAILED', 'PENDING'), "
                    + "IF(MOD(i, 3) = 1 AND i <= 16800, 1, 0), "
                    + "TIMESTAMP('2026-01-01 00:00:00') + INTERVAL i SECOND, "
                    + "IF(MOD(i, 3) = 1 AND i <= 16800, TIMESTAMP('2000-01-01 00:00:00'), NULL) "
                    + "FROM n");
        }

        long start = System.nanoTime();
        List<OutboxEvent> pending = claims.claimChains(500, 10);
        List<OutboxEvent> failed = claims.claimFailed(500, 5);
        Duration elapsed = Duration.ofNanos(System.nanoTime() - start);

        Assertions.assertFalse(pending.isEmpty());
        Assertions.assertEquals(500, failed.size());
        Assertions.assertTrue(elapsed.compareTo(Duration.ofSeconds(5)) < 0, "claims took " + elapsed);
    }

    /**
     * After a long broker outage the oldest PENDING rows are those of aggregates blocked behind a
     * FAILED event, and every PENDING claim walks past them: measured 0.5 s per claim on MySQL
     * for these 100k rows, 3.5 s on MariaDB, which rewrites the correlated NOT EXISTS into a
     * materialized IN subquery (turning that off per statement made the stale-statistics test
     * above take 52 s instead). The bound only catches a plan that is no longer linear.
     */
    @Test
    void claimsStayFastWhenTheOldestPendingRowsAreBlocked() throws SQLException {
        try (Connection connection = dataSource.getConnection();
             Statement stmt = connection.createStatement()) {
            stmt.execute(QuarkusTestResMySQL.mariaDb()
                    ? "SET SESSION max_recursive_iterations = 1000000"
                    : "SET SESSION cte_max_recursion_depth = 1000000");
            stmt.execute("INSERT INTO outbox_events (id, event_type, aggregate_type, aggregate_id, payload, status, "
                    + "retry_count, created_at, next_retry_at) "
                    + "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100000) "
                    + "SELECT CONCAT('f-', i), 'E', 'A', CONCAT('agg-', i), '{}', 'FAILED', 1, "
                    + "TIMESTAMP('2026-01-01 00:00:00'), TIMESTAMP('2100-01-01 00:00:00') FROM n");
            stmt.execute("INSERT INTO outbox_events (id, event_type, aggregate_type, aggregate_id, payload, status, created_at) "
                    + "WITH RECURSIVE n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 100000) "
                    + "SELECT CONCAT('p-', i), 'E', 'A', CONCAT('agg-', i), '{}', 'PENDING', "
                    + "TIMESTAMP('2026-01-01 00:00:01') FROM n");
        }
        repository.save(event("free-1", "free", Instant.parse("2026-01-02T00:00:00Z")));

        long start = System.nanoTime();
        List<OutboxEvent> pending = claims.claimChains(500, 10);
        Duration elapsed = Duration.ofNanos(System.nanoTime() - start);

        Assertions.assertEquals(List.of("free-1"), pending.stream().map(OutboxEvent::getId).toList());
        Assertions.assertTrue(elapsed.compareTo(Duration.ofSeconds(15)) < 0, "claim took " + elapsed);
    }

    // -------------------------------------------------------------------------
    // Helpers
    // -------------------------------------------------------------------------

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

    private void seed(String aggregateId, String idPrefix, int count) {
        Instant base = Instant.now().minusSeconds(60);
        for (int i = 1; i <= count; i++) {
            repository.save(event(idPrefix + i, aggregateId, base.plusMillis(i)));
        }
    }

    private static List<String> ids(List<OutboxEvent> events) {
        return events.stream().map(OutboxEvent::getId).toList();
    }

    private void execute(String sql) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             Statement stmt = connection.createStatement()) {
            stmt.execute(sql);
        }
    }

    private String scalar(String sql) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            return rs.next() ? rs.getString(1) : null;
        }
    }

    private String status(String id) throws SQLException {
        return scalar("SELECT status FROM outbox_events WHERE id = '" + id + "'");
    }

    private Map<String, String> columnTypes() throws SQLException {
        Map<String, String> types = new HashMap<>();
        try (Connection connection = dataSource.getConnection();
             Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT column_name, column_type FROM information_schema.columns "
                     + "WHERE table_schema = DATABASE() AND table_name = 'outbox_events'")) {
            while (rs.next()) {
                types.put(rs.getString(1).toLowerCase(), rs.getString(2).toLowerCase());
            }
        }
        return types;
    }

    private List<String> indexNames() throws SQLException {
        List<String> names = new ArrayList<>();
        try (Connection connection = dataSource.getConnection();
             Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery("SELECT DISTINCT index_name FROM information_schema.statistics "
                     + "WHERE table_schema = DATABASE() AND table_name = 'outbox_events'")) {
            while (rs.next()) {
                names.add(rs.getString(1));
            }
        }
        return names;
    }
}
