package io.github.damiangrudzien.cursus.jdbc;

import io.agroal.api.AgroalDataSource;
import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.model.OutboxEventStatus;
import io.github.damiangrudzien.cursus.core.internal.OutboxHeadersSerializer;
import io.github.damiangrudzien.cursus.core.spi.OutboxBacklogStats;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import io.quarkus.test.common.QuarkusTestResource;
import io.quarkus.test.junit.QuarkusTest;
import jakarta.inject.Inject;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.sql.*;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.UUID;
import java.util.concurrent.*;

@QuarkusTest
@QuarkusTestResource(QuarkusTestResPostgres.class)
class JdbcOutboxRepositoryTestIT {

    public static final int EVENTS_COUNT = 10;
    public static final int BATCH_SIZE = 5;
    public static final int THREADS = 3;
    public static final int COUNT_LATCH = 1;
    @Inject
    private JdbcOutboxRepository jdbcOutboxRepository;

    @Inject
    private AgroalDataSource dataSource;

    @Inject
    private ClaimEventTestHelper claimEventTestHelper;

    @Inject
    private OutboxConfig outboxConfig;

    @Inject
    private OutboxJdbcConfig jdbcConfig;

    @Inject
    private OutboxHeadersSerializer headersSerializer;

    @BeforeEach
    void beforeEach() {
        for (int i = 1; i <= EVENTS_COUNT; i++) {
            OutboxEvent event = OutboxEvent.builder()
                    .eventType("OrderCreated")
                    .aggregateType("Order")
                    .aggregateId(UUID.randomUUID().toString())
                    .payload("{\"orderId\":\"%d\",\"status\":\"CREATED\",\"amount\":%.2f}".formatted(i, i * 10.0))
                    .headers(Map.of())
                    .createdAt(Instant.now())
                    .publishedAt(null)
                    .status(OutboxEventStatus.PENDING)
                    .retryCount(0)
                    .lastError(null)
                    .build();
            jdbcOutboxRepository.save(event);
        }
    }

    @AfterEach
    void afterEach() throws SQLException {
        try (var conn = dataSource.getConnection()) {
            var ps = conn.prepareStatement("TRUNCATE TABLE outbox_events");
            ps.executeUpdate();
        }
    }

    @Test
    void givenThreeParallelTasks_whenGettingOutboxEvents_ThenAllEventsDifferentForEachTask() throws SQLException {

        ExecutorService executorService = Executors.newFixedThreadPool(THREADS);
        final CountDownLatch latch = new CountDownLatch(COUNT_LATCH);

        Callable<List<String>> callableTask = () -> {
            latch.await();
            return claimEventTestHelper.getIdsInBatch(BATCH_SIZE);
        };

        Future<List<String>> submit = executorService.submit(callableTask);
        Future<List<String>> submit1 = executorService.submit(callableTask);
        Future<List<String>> submit2 = executorService.submit(callableTask);
        latch.countDown();

        try {
            List<String> listIds = submit.get();
            List<String> listIds1 = submit1.get();
            List<String> listIds2 = submit2.get();

            Assertions.assertEquals(EVENTS_COUNT, listIds.size() + listIds1.size() + listIds2.size());
            for (String id : listIds) {
                Assertions.assertFalse(listIds1.contains(id));
                Assertions.assertFalse(listIds2.contains(id));
            }
            for (String id : listIds1) {
                Assertions.assertFalse(listIds2.contains(id));
            }
        } catch (InterruptedException | ExecutionException e) {
            throw new RuntimeException(e);
        }
        executorService.shutdown();
    }

    @Test
    void givenTwoEventsWithProcessingWithOneLockedTimeInPast_whenRecoverStateLocks_thenOnlyThisEventUpdatedToPending() throws SQLException {
        long secondsToSubtract = 300L;

        List<String> idsInBatch = claimEventTestHelper.getIdsInBatch(2);
        String id1 = idsInBatch.get(0);
        String id2 = idsInBatch.get(1);
        try (Connection connection = dataSource.getConnection()) {

            try (PreparedStatement preparedStatement1 = connection.prepareStatement("UPDATE outbox_events SET locked_until = ? WHERE id = ?")) {
                // UTC calendar, not plain setObject(): JdbcOutboxRepository reads/writes this
                // naive (non-tz) column exclusively through a UTC Calendar (see JdbcOutboxRepository.utcCalendar()),
                // so this direct write needs to follow the same convention, or the comparison in
                // recoverStaleLocks() below would be off by the JVM's default-timezone offset.
                preparedStatement1.setTimestamp(1, Timestamp.from(Instant.now().minusSeconds(secondsToSubtract)),
                        Calendar.getInstance(TimeZone.getTimeZone("UTC")));
                preparedStatement1.setString(2, id1);
                preparedStatement1.executeUpdate();
            }

            long recovered = jdbcOutboxRepository.recoverStaleLocks();
            List<String> list2 = new ArrayList<>();

            try (PreparedStatement preparedStatement2 = connection.prepareStatement("SELECT status FROM outbox_events WHERE id = ?")) {
                preparedStatement2.setString(1, id1);
                ResultSet resultSet2 = preparedStatement2.executeQuery();

                while (resultSet2.next()) {
                    list2.add(resultSet2.getString(1));
                }
            }

            List<String> list3 = new ArrayList<>();
            try (PreparedStatement preparedStatement3 = connection.prepareStatement("SELECT status FROM outbox_events WHERE id = ?")) {
                preparedStatement3.setString(1, id2);
                ResultSet resultSet3 = preparedStatement3.executeQuery();

                while (resultSet3.next()) {
                    list3.add(resultSet3.getString(1));
                }
            }
            Assertions.assertEquals(1L, recovered);
            Assertions.assertEquals("PENDING", list2.get(0));
            Assertions.assertEquals("PROCESSING", list3.get(0));
        }
    }

    /**
     * Regression coverage for the {@code locked_by} guard in {@code OutboxSql.UPDATE_SQL}
     * ({@code WHERE id = ? AND (locked_by = ? OR locked_by IS NULL)}), which once had no test:
     * every test used a single repository instance/{@code instanceId},
     * so a stale update from an instance that no longer holds the lease was never exercised.
     * Simulates two application instances (two {@code JdbcOutboxRepository} objects, each with
     * its own generated {@code instanceId}, sharing the same real datasource) racing on one
     * event's lease after a stale-lock recovery hands it to the second instance.
     */
    @Test
    void givenTwoInstancesRaceOnALease_whenStaleInstanceUpdatesAfterAnotherInstanceReclaimedTheRow_thenTheStaleUpdateIsRejected()
            throws SQLException {
        JdbcOutboxRepository repoA = new JdbcOutboxRepository(dataSource, headersSerializer, outboxConfig, jdbcConfig);
        JdbcOutboxRepository repoB = new JdbcOutboxRepository(dataSource, headersSerializer, outboxConfig, jdbcConfig);

        OutboxEvent seed = buildPendingEvent("RACE", UUID.randomUUID().toString(), Instant.now());
        repoA.save(seed);

        // beforeEach() already seeded EVENTS_COUNT other PENDING events with an earlier
        // created_at, so a batch of 1 would claim one of those instead of "RACE" — claim a batch
        // big enough to cover all of them and pick "RACE" out specifically. The other claimed
        // events are harmless: they stay PROCESSING under repoA's lease, untouched by the rest
        // of this test.
        OutboxEvent claimedByA = claimEventTestHelper.claimPendingBatch(repoA, EVENTS_COUNT + 1).stream()
                .filter(event -> "RACE".equals(event.getId()))
                .findFirst()
                .orElse(null);
        Assertions.assertNotNull(claimedByA);

        // Simulate A's lease expiring while A is still "working" on it (e.g. a long GC pause or
        // a slow broker) — recovery on another instance resets the row and lets B claim it fresh,
        // exactly as JdbcOutboxRepository.recoverStaleLocks() would do for a genuinely crashed
        // instance. Same UTC-calendar convention as JdbcOutboxRepository itself (see its
        // utcCalendar() javadoc) — otherwise this raw write would disagree with recoverStaleLocks()'s
        // own comparison under a non-UTC JVM default timezone.
        try (Connection connection = dataSource.getConnection();
             PreparedStatement ps = connection.prepareStatement(
                     "UPDATE outbox_events SET locked_until = ? WHERE id = ?")) {
            ps.setTimestamp(1, Timestamp.from(Instant.now().minusSeconds(60)),
                    Calendar.getInstance(TimeZone.getTimeZone("UTC")));
            ps.setString(2, "RACE");
            ps.executeUpdate();
        }

        long recovered = repoB.recoverStaleLocks();
        Assertions.assertEquals(1L, recovered);

        OutboxEvent claimedByB = claimEventTestHelper.claimOnePending(repoB);
        Assertions.assertNotNull(claimedByB);
        Assertions.assertEquals("RACE", claimedByB.getId());

        // A doesn't know its lease was stolen — it still tries to persist its own outcome.
        claimedByA.markPublished();
        repoA.update(claimedByA);

        // The locked_by guard must have rejected A's stale write: the row must still be exactly
        // what B's claim set it to (PROCESSING), not PUBLISHED — otherwise A would have silently
        // clobbered B's in-flight claim.
        Assertions.assertEquals("PROCESSING", currentStatus("RACE"));

        // B's own update, using its own locked_by, must succeed normally.
        claimedByB.markPublished();
        repoB.update(claimedByB);
        Assertions.assertEquals("PUBLISHED", currentStatus("RACE"));
    }

    /**
     * {@code updateAll()} sends every row through the same {@code UPDATE_SQL} as {@code update()},
     * as one JDBC batch — so the {@code locked_by} guard must still apply per row: a row whose
     * lease another instance now holds is skipped, while the rest of the batch is written.
     */
    @Test
    void givenOneRowLeasedByAnotherInstance_whenUpdatingAllAsBatch_thenOnlyThatRowIsSkipped() throws SQLException {
        List<OutboxEvent> claimed = claimEventTestHelper.claimPendingBatch(jdbcOutboxRepository, EVENTS_COUNT);
        Assertions.assertEquals(EVENTS_COUNT, claimed.size());

        OutboxEvent stolen = claimed.get(0);
        try (Connection connection = dataSource.getConnection();
             PreparedStatement ps = connection.prepareStatement(
                     "UPDATE outbox_events SET locked_by = 'another-instance' WHERE id = ?")) {
            ps.setString(1, stolen.getId());
            ps.executeUpdate();
        }

        claimed.forEach(OutboxEvent::markPublished);
        jdbcOutboxRepository.updateAll(claimed);

        Assertions.assertEquals("PROCESSING", currentStatus(stolen.getId()));
        for (OutboxEvent event : claimed.subList(1, claimed.size())) {
            Assertions.assertEquals("PUBLISHED", currentStatus(event.getId()));
        }
    }

    // -------------------------------------------------------------------------
    // Chain claims (findPendingEvents(batch, maxEventsPerAggregate))
    // -------------------------------------------------------------------------

    @Test
    void givenFivePendingEventsOfOneAggregate_whenClaimingChainsOfThree_thenTheFirstThreeAreClaimedUnderOneLease()
            throws SQLException {
        String aggregateId = UUID.randomUUID().toString();
        seedAggregate(aggregateId, "C", 5, Instant.now().minusSeconds(60));

        List<OutboxEvent> claimed = claimEventTestHelper.claimChains(EVENTS_COUNT + 5, 3).stream()
                .filter(event -> aggregateId.equals(event.getAggregateId()))
                .toList();

        Assertions.assertEquals(List.of("C1", "C2", "C3"), claimed.stream().map(OutboxEvent::getId).toList());
        Assertions.assertEquals("PENDING", currentStatus("C4"));
        Assertions.assertEquals("PENDING", currentStatus("C5"));
        try (Connection connection = dataSource.getConnection();
             PreparedStatement ps = connection.prepareStatement(
                     "SELECT COUNT(DISTINCT locked_by), COUNT(DISTINCT locked_until), COUNT(*) FROM outbox_events "
                             + "WHERE id IN ('C1', 'C2', 'C3') AND status = 'PROCESSING'");
             ResultSet rs = ps.executeQuery()) {
            rs.next();
            Assertions.assertEquals(1, rs.getInt(1), "one locked_by for the whole chain");
            Assertions.assertEquals(1, rs.getInt(2), "one locked_until for the whole chain");
            Assertions.assertEquals(3, rs.getInt(3));
        }
    }

    /**
     * Identical created_at values don't matter for ordering anymore: a chain comes back in
     * insertion (seq) order — in the claim's tail query and in loadByIds() alike — so the
     * processor publishes it in the same order the claim picked it in.
     */
    @Test
    void givenChainEventsWithIdenticalCreatedAt_whenClaimed_thenTheyComeBackInInsertionOrder() {
        String aggregateId = UUID.randomUUID().toString();
        Instant sameInstant = Instant.now().minusSeconds(60);
        for (String id : List.of("T-c", "T-a", "T-d", "T-b")) {
            jdbcOutboxRepository.save(buildPendingEvent(id, aggregateId, sameInstant));
        }

        List<String> claimed = claimEventTestHelper.claimChains(EVENTS_COUNT + 4, 10).stream()
                .filter(event -> aggregateId.equals(event.getAggregateId()))
                .map(OutboxEvent::getId)
                .toList();

        Assertions.assertEquals(List.of("T-c", "T-a", "T-d", "T-b"), claimed);
    }

    /**
     * Heads claim batch slots before any tail does: a hot aggregate's chain only gets what's left
     * after every other aggregate's head, so cold aggregates are never crowded out.
     */
    @Test
    void givenHotAggregateAndColdOnes_whenClaimingChains_thenEveryHeadIsClaimedBeforeTails() {
        String hot = UUID.randomUUID().toString();
        seedAggregate(hot, "H", 20, Instant.now().minusSeconds(60));

        // 11 aggregates in total (hot + the EVENTS_COUNT cold ones from beforeEach()), batch 15.
        List<OutboxEvent> claimed = claimEventTestHelper.claimChains(15, 10);

        long hotCount = claimed.stream().filter(event -> hot.equals(event.getAggregateId())).count();
        Assertions.assertEquals(15, claimed.size());
        Assertions.assertEquals(5, hotCount, "hot chain gets only the 4 slots left after 11 heads, plus its head");
        Assertions.assertEquals(EVENTS_COUNT, claimed.size() - hotCount);
    }

    @Test
    void givenChainHeadLockedByAnotherTransaction_whenClaimingChains_thenNothingOfThatAggregateIsClaimed()
            throws SQLException {
        String aggregateId = UUID.randomUUID().toString();
        seedAggregate(aggregateId, "L", 4, Instant.now().minusSeconds(60));

        try (Connection other = dataSource.getConnection()) {
            other.setAutoCommit(false);
            try (PreparedStatement ps = other.prepareStatement("SELECT id FROM outbox_events WHERE id = 'L1' FOR UPDATE")) {
                ps.executeQuery().close();
            }

            List<OutboxEvent> claimed = claimEventTestHelper.claimChains(EVENTS_COUNT + 4, 10);

            Assertions.assertTrue(claimed.stream().noneMatch(event -> aggregateId.equals(event.getAggregateId())),
                    "a later event of an aggregate whose head is locked elsewhere must never be claimed");
            other.rollback();
        }
    }

    /**
     * A row in the middle of a chain locked by someone else would be skipped by SKIP LOCKED; the
     * prefix check must cut the chain right before it instead of leaving a gap.
     */
    @Test
    void givenRowInsideChainLockedByAnotherTransaction_whenClaimingChains_thenChainStopsBeforeIt()
            throws SQLException {
        String aggregateId = UUID.randomUUID().toString();
        seedAggregate(aggregateId, "G", 5, Instant.now().minusSeconds(60));

        try (Connection other = dataSource.getConnection()) {
            other.setAutoCommit(false);
            try (PreparedStatement ps = other.prepareStatement("SELECT id FROM outbox_events WHERE id = 'G3' FOR UPDATE")) {
                ps.executeQuery().close();
            }

            List<String> claimed = claimEventTestHelper.claimChains(EVENTS_COUNT + 5, 10).stream()
                    .filter(event -> aggregateId.equals(event.getAggregateId()))
                    .map(OutboxEvent::getId)
                    .toList();

            Assertions.assertEquals(List.of("G1", "G2"), claimed);
            other.rollback();
        }
        Assertions.assertEquals("PENDING", currentStatus("G4"));
    }

    @Test
    void givenAggregateHasFailedEvent_whenClaimingChains_thenNoPendingEventOfItIsClaimed() {
        String aggregateId = UUID.randomUUID().toString();
        OutboxEvent failed = buildPendingEvent("F0", aggregateId, Instant.now().minusSeconds(120));
        jdbcOutboxRepository.save(failed);
        failed.markFailed("boom", Duration.ZERO);
        jdbcOutboxRepository.update(failed);
        seedAggregate(aggregateId, "F", 3, Instant.now().minusSeconds(60));

        List<OutboxEvent> claimed = claimEventTestHelper.claimChains(EVENTS_COUNT + 4, 10);

        Assertions.assertTrue(claimed.stream().noneMatch(event -> aggregateId.equals(event.getAggregateId())));
    }

    /**
     * Regression test for the claim query going quadratic under stale planner statistics (see
     * the "PostgreSQL claim queries" section of OutboxSql): statistics taken while the table held
     * no PENDING/FAILED rows at all, then a sudden backlog of 30k rows — what a broker outage
     * looks like before autovacuum catches up. The correlated-subquery form needed 7.5–54 s per
     * claim on this data, the current ordered walk a small fraction of the bound, which is
     * deliberately generous so this only catches a plan regression, not a slow CI machine.
     */
    @Test
    void givenStaleStatisticsAndSuddenBacklog_whenClaiming_thenClaimStaysFast() throws SQLException {
        try (Connection connection = dataSource.getConnection();
             Statement stmt = connection.createStatement()) {
            stmt.execute("TRUNCATE TABLE outbox_events");
            stmt.execute("INSERT INTO outbox_events (id, event_type, aggregate_type, aggregate_id, payload, status, created_at) "
                    + "SELECT 'hist-' || g, 'E', 'A', 'hist-' || g, '{}', 'PUBLISHED', now() FROM generate_series(1, 100) g");
            stmt.execute("ANALYZE outbox_events");
            stmt.execute("INSERT INTO outbox_events (id, event_type, aggregate_type, aggregate_id, payload, status, retry_count, created_at, next_retry_at) "
                    + "SELECT 'o-' || a || '-' || e, 'E', 'A', 'ord-' || a, '{}', "
                    + "CASE WHEN e = 1 AND a <= 5600 THEN 'FAILED' ELSE 'PENDING' END, "
                    + "CASE WHEN e = 1 AND a <= 5600 THEN 1 ELSE 0 END, "
                    + "now() - interval '2 minutes' + ((a * 3 + e) || ' milliseconds')::interval, "
                    // A fixed past value: unambiguously before any claim's "now", whatever the
                    // session's time zone.
                    + "CASE WHEN e = 1 AND a <= 5600 THEN TIMESTAMP '2000-01-01 00:00:00' END "
                    + "FROM generate_series(1, 10000) a, generate_series(1, 3) e");
        }

        long start = System.nanoTime();
        List<OutboxEvent> pending = claimEventTestHelper.claimChains(500, 10);
        List<String> failed = claimEventTestHelper.getFailedIdsInBatch(500, 5);
        Duration elapsed = Duration.ofNanos(System.nanoTime() - start);

        Assertions.assertEquals(500, pending.size());
        Assertions.assertEquals(500, failed.size());
        Assertions.assertTrue(elapsed.compareTo(Duration.ofSeconds(5)) < 0, "claims took " + elapsed);
    }

    /**
     * Regression test for claims costing O(backlog): the claim queries used to number every
     * PENDING (FAILED) row per aggregate before picking a batch, 879 ms per claim at 300k PENDING,
     * which under sustained load let the backlog — and with it every claim — keep growing. A claim
     * must read about as many rows as it claims, not the backlog: here 80k PENDING and 40k FAILED
     * rows, and a batch of 100 may walk at most a few hundred of them.
     */
    @Test
    void givenLargeBacklog_whenClaiming_thenTheClaimWalksOnlyAboutABatchOfRows() throws SQLException {
        try (Connection connection = dataSource.getConnection();
             Statement stmt = connection.createStatement()) {
            stmt.execute("TRUNCATE TABLE outbox_events");
            stmt.execute("INSERT INTO outbox_events (id, event_type, aggregate_type, aggregate_id, payload, status, retry_count, created_at, next_retry_at) "
                    + "SELECT 'b-' || g, 'E', 'A', 'agg-' || (g % 40000), '{}', "
                    + "CASE WHEN g <= 40000 THEN 'FAILED' ELSE 'PENDING' END, "
                    + "CASE WHEN g <= 40000 THEN 1 ELSE 0 END, "
                    + "now() - interval '1 hour' + (g || ' milliseconds')::interval, "
                    + "CASE WHEN g <= 40000 THEN TIMESTAMP '2000-01-01 00:00:00' END "
                    + "FROM generate_series(1, 80000) g");
            // The FAILED rows are their aggregates' first events, so they block those aggregates'
            // PENDING ones; a second, older set of aggregates gives the PENDING claim something to take.
            stmt.execute("INSERT INTO outbox_events (id, event_type, aggregate_type, aggregate_id, payload, status, created_at) "
                    + "SELECT 'p-' || g, 'E', 'A', 'free-' || (g % 20000), '{}', 'PENDING', "
                    + "now() - interval '2 hours' + (g || ' milliseconds')::interval "
                    + "FROM generate_series(1, 40000) g");
            stmt.execute("ANALYZE outbox_events");
        }

        long pendingWalked = rowsWalked(OutboxSql.PG_LOCK_PENDING_HEADS_SQL_DEAD_BLOCKS, ps -> ps.setInt(1, 100));
        long failedWalked = rowsWalked(OutboxSql.PG_LOCK_FAILED_SQL_DEAD_BLOCKS, ps -> {
            ps.setInt(1, 5);
            ps.setTimestamp(2, Timestamp.from(Instant.now()));
            ps.setInt(3, 100);
        });

        Assertions.assertTrue(pendingWalked <= 300, "PENDING claim walked " + pendingWalked + " rows");
        Assertions.assertTrue(failedWalked <= 300, "FAILED claim walked " + failedWalked + " rows");
    }

    /**
     * The UPDATEs that lease claimed rows (and reset recovered ones) must reach them by primary
     * key. With statistics that believe PENDING rows are rare, a plain "status = 'PENDING'" guard
     * made PostgreSQL walk every PENDING row and compare it with the whole id list: 1.2 s per claim
     * of 500 at 20k PENDING in the stress cluster.
     */
    @Test
    void givenStaleStatistics_whenLeasingClaimedRows_thenTheUpdateUsesThePrimaryKey() throws SQLException {
        try (Connection connection = dataSource.getConnection();
             Statement stmt = connection.createStatement()) {
            stmt.execute("TRUNCATE TABLE outbox_events");
            stmt.execute("ANALYZE outbox_events");
            stmt.execute("INSERT INTO outbox_events (id, event_type, aggregate_type, aggregate_id, payload, status, created_at) "
                    + "SELECT 'u-' || g, 'E', 'A', 'agg-' || g, '{}', 'PENDING', now() FROM generate_series(1, 20000) g");
        }

        for (String prefix : List.of(OutboxSql.CLAIM_PENDING_SQL_PREFIX, OutboxSql.CLAIM_FAILED_SQL_PREFIX,
                OutboxSql.RECOVER_STALE_LOCKS_SQL_PREFIX)) {
            // Constants for the placeholders ("retry_count < NULL" would be folded to false).
            String sql = prefix.replace("retry_count < ?", "retry_count < 10").replace("?", "NULL")
                    + "'u-1', 'u-2', 'u-3')";
            StringBuilder plan = new StringBuilder();
            try (Connection connection = dataSource.getConnection();
                 Statement stmt = connection.createStatement();
                 ResultSet rs = stmt.executeQuery("EXPLAIN " + sql)) {
                while (rs.next()) {
                    plan.append(rs.getString(1)).append('\n');
                }
            }
            // The auto-created table's primary key is outbox_events_pkey, the scripts' pk_outbox_events.
            Assertions.assertTrue(plan.toString().matches("(?s).*(outbox_events_pkey|pk_outbox_events).*")
                    && !plan.toString().contains("idx_outbox_status_created"), sql + "\n" + plan);
        }
    }

    @FunctionalInterface
    private interface Binder {
        void bind(PreparedStatement ps) throws SQLException;
    }

    // Rows the claim query's outer scan read, from EXPLAIN ANALYZE (which runs the query, so its
    // row locks end with this autocommit statement).
    private long rowsWalked(String claimSql, Binder binder) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement ps = connection.prepareStatement("EXPLAIN (ANALYZE) " + claimSql)) {
            binder.bind(ps);
            StringBuilder plan = new StringBuilder();
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    plan.append(rs.getString(1)).append('\n');
                }
            }
            java.util.regex.Matcher scan = java.util.regex.Pattern
                    .compile("Index Scan using idx_outbox_status_created on outbox_events o .*rows=(\\d+) loops=1")
                    .matcher(plan);
            Assertions.assertTrue(scan.find(), "expected an ordered walk of idx_outbox_status_created:\n" + plan);
            return Long.parseLong(scan.group(1));
        }
    }

    private void seedAggregate(String aggregateId, String idPrefix, int count, Instant firstCreatedAt) {
        for (int i = 1; i <= count; i++) {
            jdbcOutboxRepository.save(buildPendingEvent(idPrefix + i, aggregateId, firstCreatedAt.plusMillis(i)));
        }
    }

    /**
     * Auto-create must produce the same timezone-aware timestamp columns as the Flyway
     * script (TIMESTAMPTZ on PostgreSQL), and store instants unshifted.
     */
    @Test
    void givenAutoCreatedTable_thenTimestampColumnsAreTimestamptzAndKeepTheirInstants() throws SQLException {
        OutboxEvent event = buildPendingEvent("TZ-1", UUID.randomUUID().toString(), Instant.parse("2026-01-02T03:04:05.678Z"));
        jdbcOutboxRepository.save(event);

        try (Connection connection = dataSource.getConnection();
             Statement stmt = connection.createStatement()) {
            try (ResultSet rs = stmt.executeQuery("SELECT column_name, data_type FROM information_schema.columns "
                    + "WHERE table_name = 'outbox_events' AND column_name IN "
                    + "('created_at', 'published_at', 'locked_until', 'next_retry_at')")) {
                int columns = 0;
                while (rs.next()) {
                    columns++;
                    Assertions.assertEquals("timestamp with time zone", rs.getString(2), rs.getString(1));
                }
                Assertions.assertEquals(4, columns);
            }
            try (ResultSet rs = stmt.executeQuery("SELECT created_at FROM outbox_events WHERE id = 'TZ-1'")) {
                Assertions.assertTrue(rs.next());
                Assertions.assertEquals(event.getCreatedAt(), rs.getObject(1, java.time.OffsetDateTime.class).toInstant());
            }
        }
    }

    /**
     * Auto-create must produce the aggregate-seq index the Flyway script creates, and the
     * lease-expiry index stale-lock recovery runs on every cycle.
     */
    @Test
    void givenAutoCreatedTable_thenTheClaimAndRecoveryIndexesExist() throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement ps = connection.prepareStatement(
                     "SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 'outbox_events' "
                             + "AND indexname IN ('idx_outbox_aggregate_seq', 'idx_outbox_status_locked_until')");
             ResultSet rs = ps.executeQuery()) {
            Map<String, String> indexes = new java.util.HashMap<>();
            while (rs.next()) {
                indexes.put(rs.getString(1), rs.getString(2));
            }
            Assertions.assertTrue(indexes.getOrDefault("idx_outbox_aggregate_seq", "").contains("(aggregate_id, status, seq)"),
                    "Unexpected or missing idx_outbox_aggregate_seq: " + indexes);
            Assertions.assertTrue(indexes.getOrDefault("idx_outbox_status_locked_until", "").contains("(status, locked_until)"),
                    "Unexpected or missing idx_outbox_status_locked_until: " + indexes);
        }
    }

    private String currentStatus(String id) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement ps = connection.prepareStatement("SELECT status FROM outbox_events WHERE id = ?")) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getString(1) : null;
            }
        }
    }

    @Test
    void givenThreeEventsOfSameAggregate_whenClaimingPendingBatch_thenOnlyEarliestIsClaimed() throws SQLException {
        String aggregateId = UUID.randomUUID().toString();

        jdbcOutboxRepository.save(buildPendingEvent("A", aggregateId, Instant.now()));
        jdbcOutboxRepository.save(buildPendingEvent("B", aggregateId, Instant.now()));
        jdbcOutboxRepository.save(buildPendingEvent("C", aggregateId, Instant.now()));

        List<String> pendingBatch = claimEventTestHelper.getIdsInBatch(15);

        Assertions.assertTrue(pendingBatch.contains("A"));
        Assertions.assertFalse(pendingBatch.contains("B"));
        Assertions.assertFalse(pendingBatch.contains("C"));
    }

    /**
     * An aggregate's order is its insertion order (the database-assigned seq column),
     * not created_at — which comes from the application's clock and can be skewed between
     * instances or set by the caller. Here the first-inserted event carries the latest createdAt,
     * as if written by an instance whose clock runs ahead; it must still be claimed first, and
     * chains must follow insertion order too.
     */
    @Test
    void givenCreatedAtContradictsInsertionOrder_whenClaiming_thenInsertionOrderWins() {
        String aggregateId = UUID.randomUUID().toString();
        Instant now = Instant.now();
        jdbcOutboxRepository.save(buildPendingEvent("SKEW-1", aggregateId, now.plusSeconds(300)));
        jdbcOutboxRepository.save(buildPendingEvent("SKEW-2", aggregateId, now.minusSeconds(300)));
        jdbcOutboxRepository.save(buildPendingEvent("SKEW-3", aggregateId, now));

        List<String> chain = claimEventTestHelper.claimChains(EVENTS_COUNT + 3, 10).stream()
                .filter(event -> aggregateId.equals(event.getAggregateId()))
                .map(OutboxEvent::getId)
                .toList();

        Assertions.assertEquals(List.of("SKEW-1", "SKEW-2", "SKEW-3"), chain);
    }

    /**
     * Regression test for the bug where LOCK_PENDING_SQL's earliest-per-aggregate predicate
     * matched on created_at's value ({@code created_at = (SELECT MIN(created_at) ...)}) instead
     * of a specific row's id: two events of the same aggregate sharing an identical
     * {@code createdAt} both satisfied that predicate and could be claimed together in the same
     * batch, violating the one-event-per-aggregate guarantee. Both events here are saved with
     * the exact same {@link Instant} on purpose (a real, if rare, possibility even at full
     * column precision, and the previous default behavior on MySQL/MariaDB's TIMESTAMP/DATETIME,
     * which truncate to whole seconds) to force that tie independently of column precision.
     */
    @Test
    void givenTwoEventsOfSameAggregateWithIdenticalCreatedAt_whenClaimingPendingBatch_thenOnlyOneIsClaimed() throws SQLException {
        String aggregateId = UUID.randomUUID().toString();
        Instant sameInstant = Instant.now();

        jdbcOutboxRepository.save(buildPendingEvent("A", aggregateId, sameInstant));
        jdbcOutboxRepository.save(buildPendingEvent("B", aggregateId, sameInstant));

        List<String> pendingBatch = claimEventTestHelper.getIdsInBatch(15);

        long claimedFromAggregate = pendingBatch.stream()
                .filter(id -> id.equals("A") || id.equals("B"))
                .count();
        Assertions.assertEquals(1, claimedFromAggregate,
                "exactly one of the two same-aggregate, same-created_at events must be claimed, not both");
    }

    @Test
    void givenEarliestEventOfAggregatePublished_whenClaimingPendingBatchAgain_thenNextEarliestIsClaimed() throws SQLException {
        String aggregateId = UUID.randomUUID().toString();

        OutboxEvent eventA = buildPendingEvent("A", aggregateId, Instant.now());
        OutboxEvent eventB = buildPendingEvent("B", aggregateId, Instant.now());
        OutboxEvent eventC = buildPendingEvent("C", aggregateId, Instant.now());
        jdbcOutboxRepository.save(eventA);
        jdbcOutboxRepository.save(eventB);
        jdbcOutboxRepository.save(eventC);

        claimEventTestHelper.getIdsInBatch(15); // claims A, moves it to PROCESSING

        eventA.markPublished();
        jdbcOutboxRepository.update(eventA);

        List<String> nextBatch = claimEventTestHelper.getIdsInBatch(15);

        Assertions.assertTrue(nextBatch.contains("B"));
        Assertions.assertFalse(nextBatch.contains("C"));
    }

    @Test
    void givenAggregateHasFailedEventAwaitingRetry_whenClaimingPendingBatch_thenNewerPendingEventOfSameAggregateIsNotClaimed() throws SQLException {
        String aggregateId = UUID.randomUUID().toString();

        OutboxEvent oldEvent = buildPendingEvent("OLD", aggregateId, Instant.now().minusSeconds(60));
        jdbcOutboxRepository.save(oldEvent);
        oldEvent.markFailed("boom", Duration.ZERO);
        jdbcOutboxRepository.update(oldEvent);

        jdbcOutboxRepository.save(buildPendingEvent("NEW", aggregateId, Instant.now()));

        List<String> pendingBatch = claimEventTestHelper.getIdsInBatch(15);
        Assertions.assertFalse(pendingBatch.contains("NEW"));

        List<String> failedBatch = claimEventTestHelper.getFailedIdsInBatch(15, 5);
        Assertions.assertTrue(failedBatch.contains("OLD"));
    }

    /**
     * Regression coverage for {@code mapRow} not mapping {@code next_retry_at} back into the
     * domain object on read — {@code nextRetryAt} was set correctly in the database (used
     * correctly by {@code LOCK_FAILED_SQL}'s own {@code WHERE} clause, as proven by the test
     * above) but silently came back {@code null} on every {@code OutboxEvent} loaded from a
     * query, a trap for any future code reading it off a freshly-claimed event.
     */
    @Test
    void givenFailedEventWithNextRetryAt_whenClaimed_thenNextRetryAtIsPopulatedOnTheLoadedEvent() {
        OutboxEvent event = buildPendingEvent("RETRY-AT", UUID.randomUUID().toString(), Instant.now().minusSeconds(60));
        jdbcOutboxRepository.save(event);
        event.markFailed("boom", Duration.ZERO); // nextRetryAt = now (Duration.ZERO base delay)
        jdbcOutboxRepository.update(event);

        List<OutboxEvent> reclaimed = claimEventTestHelper.getFailedEventsInBatch(15, 5);

        OutboxEvent reloaded = reclaimed.stream()
                .filter(e -> "RETRY-AT".equals(e.getId()))
                .findFirst()
                .orElseThrow();
        Assertions.assertNotNull(reloaded.getNextRetryAt());
    }

    @Test
    void givenDeadEvent_whenRequeued_thenBecomesPendingWithClearedFieldsAndIsIdempotent() throws SQLException {
        OutboxEvent event = buildPendingEvent("DEAD1", UUID.randomUUID().toString(), Instant.now());
        jdbcOutboxRepository.save(event);
        event.markFailed("boom", Duration.ZERO);
        jdbcOutboxRepository.update(event);
        event.markDead();
        jdbcOutboxRepository.update(event);
        Assertions.assertEquals("DEAD", currentStatus("DEAD1"));

        boolean requeued = jdbcOutboxRepository.requeueDeadEvent("DEAD1");

        Assertions.assertTrue(requeued);
        Assertions.assertEquals("PENDING", currentStatus("DEAD1"));
        Assertions.assertEquals(0, currentRetryCount("DEAD1"));

        // A no-op on anything that isn't currently DEAD — including the same id right after a
        // successful requeue, since it's PENDING again by then.
        boolean requeuedAgain = jdbcOutboxRepository.requeueDeadEvent("DEAD1");
        Assertions.assertFalse(requeuedAgain);
    }

    @Test
    void givenMultipleDeadEvents_whenFindingDeadEventsPage_thenReturnsOldestFirstPaginated() throws SQLException {
        for (String id : List.of("D1", "D2", "D3")) {
            OutboxEvent event = buildPendingEvent(id, UUID.randomUUID().toString(), Instant.now());
            jdbcOutboxRepository.save(event);
            event.markFailed("boom", Duration.ZERO);
            jdbcOutboxRepository.update(event);
            event.markDead();
            jdbcOutboxRepository.update(event);
        }

        List<OutboxEvent> page1 = jdbcOutboxRepository.findByStatus(OutboxEventStatus.DEAD, 0, 2);
        List<OutboxEvent> page2 = jdbcOutboxRepository.findByStatus(OutboxEventStatus.DEAD, 2, 2);

        Assertions.assertEquals(List.of("D1", "D2"), page1.stream().map(OutboxEvent::getId).toList());
        Assertions.assertEquals(List.of("D3"), page2.stream().map(OutboxEvent::getId).toList());
        Assertions.assertTrue(jdbcOutboxRepository.findByStatus(OutboxEventStatus.DEAD, 3, 2).isEmpty());
    }

    @Test
    void givenMultipleFailedEvents_whenFindingFailedEventsPage_thenReturnsSoonestDueFirstPaginated() throws SQLException {
        // Base delays deliberately out of chronological creation order, to prove the page is
        // sorted by next_retry_at and not by insertion/created_at order.
        record FailedEvent(String id, Duration baseDelay) {
        }
        for (FailedEvent f : List.of(new FailedEvent("F1", Duration.ofMinutes(3)),
                new FailedEvent("F2", Duration.ofMinutes(1)), new FailedEvent("F3", Duration.ofMinutes(2)))) {
            OutboxEvent event = buildPendingEvent(f.id(), UUID.randomUUID().toString(), Instant.now());
            jdbcOutboxRepository.save(event);
            event.markFailed("boom", f.baseDelay());
            jdbcOutboxRepository.update(event);
        }

        List<OutboxEvent> page1 = jdbcOutboxRepository.findByStatus(OutboxEventStatus.FAILED, 0, 2);
        List<OutboxEvent> page2 = jdbcOutboxRepository.findByStatus(OutboxEventStatus.FAILED, 2, 2);

        Assertions.assertEquals(List.of("F2", "F3"), page1.stream().map(OutboxEvent::getId).toList());
        Assertions.assertEquals(List.of("F1"), page2.stream().map(OutboxEvent::getId).toList());
        Assertions.assertTrue(jdbcOutboxRepository.findByStatus(OutboxEventStatus.FAILED, 3, 2).isEmpty());
    }

    @Test
    void givenEventsInVariousStatuses_whenCountingByStatus_thenCountsAreCorrect() throws SQLException {
        // beforeEach() already seeded EVENTS_COUNT PENDING events.

        OutboxEvent failedEvent = buildPendingEvent(UUID.randomUUID().toString(), UUID.randomUUID().toString(), Instant.now());
        jdbcOutboxRepository.save(failedEvent);
        failedEvent.markFailed("boom", Duration.ZERO);
        jdbcOutboxRepository.update(failedEvent);

        OutboxEvent deadEvent = buildPendingEvent(UUID.randomUUID().toString(), UUID.randomUUID().toString(), Instant.now());
        jdbcOutboxRepository.save(deadEvent);
        deadEvent.markFailed("boom", Duration.ZERO);
        jdbcOutboxRepository.update(deadEvent);
        deadEvent.markDead();
        jdbcOutboxRepository.update(deadEvent);

        Assertions.assertEquals(EVENTS_COUNT, jdbcOutboxRepository.countByStatus(OutboxEventStatus.PENDING));
        Assertions.assertEquals(1, jdbcOutboxRepository.countByStatus(OutboxEventStatus.FAILED));
        Assertions.assertEquals(1, jdbcOutboxRepository.countByStatus(OutboxEventStatus.DEAD));
        Assertions.assertEquals(0, jdbcOutboxRepository.countByStatus(OutboxEventStatus.PUBLISHED));
    }

    /**
     * Regression coverage for batched cleanup deletes (each {@code deletePublishedOlderThan}
     * call must respect {@code batchSize} via {@code LIMIT}, not delete every eligible row in one
     * statement — see {@code OutboxSql.DELETE_PUBLISHED_BATCH_SQL}). {@code OutboxProcessor}
     * itself loops calling this until a call returns fewer than {@code batchSize}; this test
     * exercises the repository method directly, one call at a time, to pin down exactly how many
     * rows a single call deletes.
     */
    @Test
    void givenMorePublishedRowsThanBatchSize_whenDeletingPublishedOlderThan_thenEachCallDeletesAtMostOneBatch()
            throws SQLException {
        for (int i = 0; i < 5; i++) {
            OutboxEvent event = buildPendingEvent(UUID.randomUUID().toString(), UUID.randomUUID().toString(), Instant.now());
            jdbcOutboxRepository.save(event);
            event.markPublished();
            jdbcOutboxRepository.update(event);
        }

        // olderThan = -1 day: the cutoff is a day in the future, so every row published "just now"
        // in this test is unambiguously older than it, regardless of clock resolution.
        Assertions.assertEquals(2, jdbcOutboxRepository.deletePublishedOlderThan(Duration.ofDays(-1), 2));
        Assertions.assertEquals(2, jdbcOutboxRepository.deletePublishedOlderThan(Duration.ofDays(-1), 2));
        Assertions.assertEquals(1, jdbcOutboxRepository.deletePublishedOlderThan(Duration.ofDays(-1), 2),
                "5 rows over batches of 2 must leave exactly 1 for the third call");
        Assertions.assertEquals(0, jdbcOutboxRepository.deletePublishedOlderThan(Duration.ofDays(-1), 2),
                "no eligible rows must remain after all batches");
    }

    @Test
    void givenMixedStatusEvents_whenComputingBacklogStats_thenCountsExcludePublishedAndOldestPendingAgeIsNonNegative()
            throws SQLException {
        // beforeEach() already seeded EVENTS_COUNT PENDING events.

        OutboxEvent failedEvent = buildPendingEvent(UUID.randomUUID().toString(), UUID.randomUUID().toString(), Instant.now());
        jdbcOutboxRepository.save(failedEvent);
        failedEvent.markFailed("boom", Duration.ZERO);
        jdbcOutboxRepository.update(failedEvent);

        OutboxEvent deadEvent = buildPendingEvent(UUID.randomUUID().toString(), UUID.randomUUID().toString(), Instant.now());
        jdbcOutboxRepository.save(deadEvent);
        deadEvent.markFailed("boom", Duration.ZERO);
        jdbcOutboxRepository.update(deadEvent);
        deadEvent.markDead();
        jdbcOutboxRepository.update(deadEvent);

        OutboxEvent publishedEvent = buildPendingEvent(UUID.randomUUID().toString(), UUID.randomUUID().toString(), Instant.now());
        jdbcOutboxRepository.save(publishedEvent);
        publishedEvent.markPublished();
        jdbcOutboxRepository.update(publishedEvent);

        // PENDING events queued behind the FAILED (2) and the DEAD (1) event of their aggregates.
        jdbcOutboxRepository.save(buildPendingEvent("BEHIND-F1", failedEvent.getAggregateId(), Instant.now()));
        jdbcOutboxRepository.save(buildPendingEvent("BEHIND-F2", failedEvent.getAggregateId(), Instant.now()));
        jdbcOutboxRepository.save(buildPendingEvent("BEHIND-D1", deadEvent.getAggregateId(), Instant.now()));

        OutboxBacklogStats stats = jdbcOutboxRepository.currentBacklogStats();

        Assertions.assertEquals(EVENTS_COUNT + 3, stats.pendingCount(),
                "PUBLISHED must not be counted as backlog");
        Assertions.assertEquals(1, stats.failedCount());
        Assertions.assertEquals(1, stats.deadCount());
        Assertions.assertTrue(stats.oldestPendingAgeSeconds() >= 0);
        // dead-blocks-aggregate=true (the default): the DEAD event blocks its aggregate too.
        Assertions.assertEquals(2, stats.blockedAggregates());
        Assertions.assertEquals(3, stats.blockedPendingCount());
    }

    /**
     * Core regression coverage for the fixed default: before this fix, DEAD never appeared in the
     * claim queries' {@code NOT EXISTS} status list, so a later PENDING event of the same
     * aggregate as a DEAD sibling would be claimed and published — silently skipping the DEAD
     * event's place in the aggregate's history. With {@code quarkus.cursus.ordering.dead-blocks-aggregate}
     * defaulting to {@code true}, that gap can no longer happen: the aggregate stays blocked until
     * an operator resolves the DEAD event (here, via {@link JdbcOutboxRepository#requeueDeadEvent}).
     */
    @Test
    void givenDefaultDeadBlocksAggregate_whenAggregateHasDeadEvent_thenLaterPendingEventOfSameAggregateStaysBlockedUntilRequeued()
            throws SQLException {
        String aggregateId = UUID.randomUUID().toString();

        OutboxEvent oldEvent = buildPendingEvent("OLD-DEAD", aggregateId, Instant.now().minusSeconds(60));
        jdbcOutboxRepository.save(oldEvent);
        oldEvent.markFailed("boom", Duration.ZERO);
        jdbcOutboxRepository.update(oldEvent);
        oldEvent.markDead();
        jdbcOutboxRepository.update(oldEvent);

        jdbcOutboxRepository.save(buildPendingEvent("NEW-PENDING", aggregateId, Instant.now()));

        List<String> pendingBatch = claimEventTestHelper.getIdsInBatch(15);
        Assertions.assertFalse(pendingBatch.contains("NEW-PENDING"),
                "a DEAD sibling must keep blocking later PENDING events of the same aggregate by default");

        Assertions.assertTrue(jdbcOutboxRepository.requeueDeadEvent("OLD-DEAD"));

        List<String> nextBatch = claimEventTestHelper.getIdsInBatch(15);
        Assertions.assertTrue(nextBatch.contains("OLD-DEAD"), "the requeued event must be claimable again");
        Assertions.assertFalse(nextBatch.contains("NEW-PENDING"),
                "OLD-DEAD is PROCESSING again after being reclaimed, so it must still block NEW-PENDING");
    }

    /**
     * Exercises the opt-out path ({@code OutboxSql.LOCK_PENDING_SQL_DEAD_ALLOWS}) explicitly,
     * since the CDI-managed repository in every other test in this class always uses the default
     * (blocking) configuration.
     */
    @Test
    void givenDeadBlocksAggregateDisabled_whenAggregateHasDeadEvent_thenLaterPendingEventOfSameAggregateIsStillClaimable()
            throws SQLException {
        SmallRyeConfig nonBlockingSmallRyeConfig = new SmallRyeConfigBuilder()
                .withMapping(OutboxConfig.class)
                .withDefaultValue("quarkus.cursus.ordering.dead-blocks-aggregate", "false")
                .build();
        OutboxConfig nonBlockingConfig = nonBlockingSmallRyeConfig.getConfigMapping(OutboxConfig.class);
        JdbcOutboxRepository nonBlockingRepo = new JdbcOutboxRepository(dataSource, headersSerializer, nonBlockingConfig, jdbcConfig);

        String aggregateId = UUID.randomUUID().toString();
        OutboxEvent oldEvent = buildPendingEvent("OLD-DEAD-2", aggregateId, Instant.now().minusSeconds(60));
        nonBlockingRepo.save(oldEvent);
        oldEvent.markFailed("boom", Duration.ZERO);
        nonBlockingRepo.update(oldEvent);
        oldEvent.markDead();
        nonBlockingRepo.update(oldEvent);

        nonBlockingRepo.save(buildPendingEvent("NEW-PENDING-2", aggregateId, Instant.now()));

        List<OutboxEvent> claimed = claimEventTestHelper.claimPendingBatch(nonBlockingRepo, 15);
        Assertions.assertTrue(claimed.stream().anyMatch(e -> "NEW-PENDING-2".equals(e.getId())),
                "with dead-blocks-aggregate=false, a later PENDING event of the same aggregate must remain claimable");
    }

    private int currentRetryCount(String id) throws SQLException {
        try (Connection connection = dataSource.getConnection();
             PreparedStatement ps = connection.prepareStatement("SELECT retry_count FROM outbox_events WHERE id = ?")) {
            ps.setString(1, id);
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getInt(1) : -1;
            }
        }
    }

    private OutboxEvent buildPendingEvent(String id, String aggregateId, Instant createdAt) {
        return OutboxEvent.builder()
                .id(id)
                .eventType("OrderCreated")
                .aggregateType("Order")
                .aggregateId(aggregateId)
                .payload("{\"orderId\":\"1\",\"status\":\"CREATED\",\"amount\":10.0}")
                .headers(Map.of())
                .createdAt(createdAt)
                .publishedAt(null)
                .status(OutboxEventStatus.PENDING)
                .retryCount(0)
                .lastError(null).build();
    }
}
