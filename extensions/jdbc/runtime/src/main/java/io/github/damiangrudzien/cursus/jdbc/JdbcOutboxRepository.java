package io.github.damiangrudzien.cursus.jdbc;

import io.agroal.api.AgroalDataSource;
import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.core.internal.OutboxHeadersSerializer;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.model.OutboxEventStatus;
import io.github.damiangrudzien.cursus.core.spi.OutboxAdministration;
import io.github.damiangrudzien.cursus.core.spi.OutboxBacklogStats;
import io.github.damiangrudzien.cursus.core.spi.OutboxPersistenceException;
import io.github.damiangrudzien.cursus.core.spi.OutboxRepository;
import io.github.damiangrudzien.cursus.core.spi.OutboxStatsProvider;
import io.github.damiangrudzien.cursus.core.spi.StaleLockRecoverable;
import io.github.damiangrudzien.cursus.core.spi.StaleLockRelease;
import io.quarkus.agroal.runtime.AgroalDataSourceUtil;
import io.quarkus.arc.properties.IfBuildProperty;
import io.quarkus.datasource.common.runtime.DataSourceUtil;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.SQLTransactionRollbackException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.sql.Types;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Calendar;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Set;
import java.util.TimeZone;
import java.util.UUID;

/**
 * {@link OutboxRepository} on a JDBC datasource (PostgreSQL, MySQL, MariaDB), safe for several
 * instances, with the optional SPIs for operators, statistics and leases.
 * <ul>
 *   <li>A claim locks rows with {@code SELECT ... FOR UPDATE SKIP LOCKED}, so two instances never
 *       pick the same one, and takes only an aggregate's earliest claimable event, plus the
 *       gap-free run of PENDING events after it (a chain).</li>
 *   <li>Claimed rows go {@code PROCESSING} under a lease, which {@link #recoverStaleLocks()} resets
 *       once it has expired, and {@link #releaseStaleLocks()} on graceful shutdown.</li>
 * </ul>
 * The table comes from auto-create ({@code quarkus.cursus.jdbc.auto-create-table}) or from the
 * Flyway and Liquibase scripts under {@code db/} in this jar. {@code headers} is stored as plain
 * JSON, so don't put secrets there. On MySQL and MariaDB run the datasource at
 * {@code READ COMMITTED}: at their default isolation level, claims deadlock with concurrent outbox
 * inserts, which fails business transactions.
 * <p>
 * Applications don't call this class: they use {@code OutboxService} and
 * {@link OutboxAdministration}.
 */
@ApplicationScoped
@IfBuildProperty(name = "quarkus.cursus.repository.type", stringValue = "jdbc", enableIfMissing = true)
public class JdbcOutboxRepository
        implements OutboxRepository, StaleLockRecoverable, StaleLockRelease, OutboxStatsProvider, OutboxAdministration {

    private static final Logger log = Logger.getLogger(JdbcOutboxRepository.class);

    private final String instanceId = UUID.randomUUID().toString();

    private final Duration leaseDuration;

    private final AgroalDataSource dataSource;
    private final OutboxHeadersSerializer headersSerializer;

    // Selected once by quarkus.cursus.ordering.dead-blocks-aggregate.
    private final String lockPendingSql;
    private final String lockPendingHeadsSql;
    private final String lockFailedSql;
    private final String pgLockPendingHeadsSql;
    private final String pgLockFailedSql;
    private final String blockedBacklogSql;
    private final String recheckHeadsSqlPrefix;
    private final String pgBlockedBacklogSql;

    private volatile OutboxSql.Dialect dialect;

    @Inject
    JdbcOutboxRepository(OutboxJdbcBuildTimeConfig buildTimeConfig,
                         OutboxHeadersSerializer headersSerializer,
                         OutboxConfig config,
                         OutboxJdbcConfig jdbcConfig) {
        this(dataSource(buildTimeConfig), headersSerializer, config, jdbcConfig);
    }

    // By name: the build validated that it exists, so this fails only if deactivated at runtime.
    private static AgroalDataSource dataSource(OutboxJdbcBuildTimeConfig buildTimeConfig) {
        return AgroalDataSourceUtil.dataSourceInstance(
                buildTimeConfig.datasource().orElse(DataSourceUtil.DEFAULT_DATASOURCE_NAME)).get();
    }

    // For the tests: a repository on a given datasource.
    JdbcOutboxRepository(AgroalDataSource dataSource,
                         OutboxHeadersSerializer headersSerializer,
                         OutboxConfig config,
                         OutboxJdbcConfig jdbcConfig) {
        this.dataSource = dataSource;
        this.headersSerializer = headersSerializer;
        this.leaseDuration = jdbcConfig.leaseDuration();

        boolean deadBlocksAggregate = config.ordering().deadBlocksAggregate();
        this.lockPendingSql = deadBlocksAggregate
                ? OutboxSql.LOCK_PENDING_SQL_DEAD_BLOCKS : OutboxSql.LOCK_PENDING_SQL_DEAD_ALLOWS;
        this.lockPendingHeadsSql = deadBlocksAggregate
                ? OutboxSql.LOCK_PENDING_HEADS_SQL_DEAD_BLOCKS : OutboxSql.LOCK_PENDING_HEADS_SQL_DEAD_ALLOWS;
        this.pgLockPendingHeadsSql = deadBlocksAggregate
                ? OutboxSql.PG_LOCK_PENDING_HEADS_SQL_DEAD_BLOCKS : OutboxSql.PG_LOCK_PENDING_HEADS_SQL_DEAD_ALLOWS;
        this.blockedBacklogSql = deadBlocksAggregate
                ? OutboxSql.BLOCKED_BACKLOG_SQL_DEAD_BLOCKS : OutboxSql.BLOCKED_BACKLOG_SQL_DEAD_ALLOWS;
        this.recheckHeadsSqlPrefix = deadBlocksAggregate
                ? OutboxSql.RECHECK_HEADS_SQL_PREFIX_DEAD_BLOCKS : OutboxSql.RECHECK_HEADS_SQL_PREFIX_DEAD_ALLOWS;
        this.pgBlockedBacklogSql = deadBlocksAggregate
                ? OutboxSql.PG_BLOCKED_BACKLOG_SQL_DEAD_BLOCKS : OutboxSql.PG_BLOCKED_BACKLOG_SQL_DEAD_ALLOWS;
        this.pgLockFailedSql = deadBlocksAggregate
                ? OutboxSql.PG_LOCK_FAILED_SQL_DEAD_BLOCKS : OutboxSql.PG_LOCK_FAILED_SQL_DEAD_ALLOWS;
        this.lockFailedSql = deadBlocksAggregate
                ? OutboxSql.LOCK_FAILED_SQL_DEAD_BLOCKS : OutboxSql.LOCK_FAILED_SQL_DEAD_ALLOWS;
    }

    @FunctionalInterface
    private interface SqlBinder {
        void bind(PreparedStatement ps) throws SQLException;
    }

    private int executeUpdate(String sql, String errorMessage, SqlBinder binder) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {

            binder.bind(ps);
            return ps.executeUpdate();

        } catch (SQLException e) {
            throw new OutboxPersistenceException(errorMessage, e, isTransactionConflict(e));
        }
    }

    @Override
    public void save(OutboxEvent event) {
        executeUpdate(OutboxSql.INSERT_SQL, "Failed to save outbox event: " + event.getId(), ps -> {
            ps.setString(1, event.getId());
            ps.setString(2, event.getEventType());
            ps.setString(3, event.getAggregateType());
            ps.setString(4, event.getAggregateId());
            ps.setString(5, event.getPayload());
            ps.setString(6, headersSerializer.serialize(event.getHeaders()));
            ps.setString(7, event.getStatus().name());
            ps.setInt(8, event.getRetryCount());
            ps.setString(9, event.getLastError());
            setUtcTimestamp(ps, 10, event.getCreatedAt());
            setUtcTimestamp(ps, 11, null);
            setUtcTimestamp(ps, 12, null);
            ps.setString(13, null);
        });
    }

    @Override
    public List<OutboxEvent> findPendingEvents(int batchSize) {
        return claimEvents(
                batchSize,
                conn -> {
                    PreparedStatement ps = conn.prepareStatement(
                            isPostgres(conn) ? pgLockPendingHeadsSql : lockPendingSql);
                    ps.setInt(1, batchSize);
                    return ps;
                },
                this::withoutOvertakingHeads,
                (conn, ids, lease) -> {
                    PreparedStatement ps = conn.prepareStatement(
                            withIdList(OutboxSql.CLAIM_PENDING_SQL_PREFIX, ids.size()));
                    ps.setTimestamp(1, lease, utcCalendar());
                    ps.setString(2, instanceId);
                    bindIds(ps, 3, ids);
                    return ps;
                }
        );
    }

    /**
     * Claims heads like a one-event claim, so that a few hot aggregates can't crowd out cold ones,
     * then fills the remaining capacity with their chains' next events, all under one lease. Runs
     * in the caller's JTA transaction, like {@link #claimEvents}.
     */
    @Override
    public List<OutboxEvent> findPendingEvents(int batchSize, int maxEventsPerAggregate) {
        if (maxEventsPerAggregate <= 1) return findPendingEvents(batchSize);
        if (batchSize <= 0) return List.of();

        List<String> claimedIds = new ArrayList<>();
        Timestamp leaseExpiry = Timestamp.from(Instant.now().plus(leaseDuration));

        try (Connection conn = dataSource.getConnection()) {
            boolean pg = isPostgres(conn);
            List<ChainHead> heads = new ArrayList<>();
            try (PreparedStatement ps = conn.prepareStatement(pg ? pgLockPendingHeadsSql : lockPendingHeadsSql)) {
                ps.setInt(1, batchSize);
                try (ResultSet rs = ps.executeQuery()) {
                    while (rs.next()) {
                        heads.add(new ChainHead(rs.getString("id"), rs.getString("aggregate_id"),
                                rs.getLong("seq"), rs.getBoolean("has_tail")));
                    }
                }
            }
            Set<String> kept = new HashSet<>(withoutOvertakingHeads(conn, heads.stream().map(ChainHead::id).toList()));
            heads.removeIf(head -> !kept.contains(head.id()));
            if (heads.isEmpty()) {
                return List.of();
            }

            heads.forEach(head -> claimedIds.add(head.id()));
            int remaining = batchSize - heads.size();
            if (pg) {
                claimedIds.addAll(lockChainTailsPostgres(conn, heads, maxEventsPerAggregate, remaining));
            } else {
                for (ChainHead head : heads) {
                    if (remaining <= 0) break;
                    if (!head.hasTail()) continue;

                    List<String> tail = lockChainTail(conn, head, Math.min(maxEventsPerAggregate - 1, remaining));
                    claimedIds.addAll(tail);
                    remaining -= tail.size();
                }
            }

            try (PreparedStatement claimPs = conn.prepareStatement(
                    withIdList(OutboxSql.CLAIM_PENDING_SQL_PREFIX, claimedIds.size()))) {
                claimPs.setTimestamp(1, leaseExpiry, utcCalendar());
                claimPs.setString(2, instanceId);
                bindIds(claimPs, 3, claimedIds);
                claimPs.executeUpdate();
            }

            log.debugf("Claimed %s event(s) in %s chain(s) for processing (instanceId=%s).",
                    claimedIds.size(), heads.size(), instanceId);

        } catch (SQLException e) {
            // Unchecked, so that the transaction rolls back and releases the row locks.
            throw new OutboxPersistenceException("Failed to claim outbox event chains", e, isTransactionConflict(e));
        }

        return loadByIds(claimedIds);
    }

    private record ChainHead(String id, String aggregateId, long seq, boolean hasTail) {
    }

    // Rows come back numbered within their aggregate, the head being 1, so each tail is cut at the
    // first missing number. Capacity goes to the first heads' chains first. Rows locked here but
    // not kept stay PENDING.
    private List<String> lockChainTailsPostgres(Connection conn, List<ChainHead> heads,
                                                int maxEventsPerAggregate, int remaining) throws SQLException {
        if (remaining <= 0) return List.of();
        List<String> aggregateIds = heads.stream().filter(ChainHead::hasTail).map(ChainHead::aggregateId).toList();
        if (aggregateIds.isEmpty()) return List.of();

        Map<String, List<String>> tails = new HashMap<>();
        Set<String> gapped = new HashSet<>();
        try (PreparedStatement ps = conn.prepareStatement(OutboxSql.PG_LOCK_PENDING_TAILS_SQL)) {
            ps.setArray(1, conn.createArrayOf("varchar", aggregateIds.toArray()));
            ps.setInt(2, maxEventsPerAggregate);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    String aggregateId = rs.getString("aggregate_id");
                    if (gapped.contains(aggregateId)) continue;

                    List<String> tail = tails.computeIfAbsent(aggregateId, id -> new ArrayList<>());
                    if (rs.getLong("rn") == tail.size() + 2) {
                        tail.add(rs.getString("id"));
                    } else {
                        gapped.add(aggregateId);
                    }
                }
            }
        }

        List<String> claimed = new ArrayList<>();
        for (ChainHead head : heads) {
            if (remaining <= 0) break;
            List<String> tail = tails.getOrDefault(head.aggregateId(), List.of());
            List<String> taken = tail.subList(0, Math.min(tail.size(), remaining));
            claimed.addAll(taken);
            remaining -= taken.size();
        }
        return claimed;
    }

    // The longest common prefix of the locked and the visible tail: the locked list can only miss
    // rows, so the first mismatch is the first gap. Rows dropped here stay PENDING.
    private List<String> lockChainTail(Connection conn, ChainHead head, int limit) throws SQLException {
        List<String> locked = queryChainTail(conn, OutboxSql.LOCK_PENDING_TAIL_SQL, head, limit);
        if (locked.isEmpty()) return locked;

        List<String> visible = queryChainTail(conn, OutboxSql.SELECT_PENDING_TAIL_SQL, head, limit);
        int prefix = 0;
        while (prefix < locked.size() && prefix < visible.size()
                && locked.get(prefix).equals(visible.get(prefix))) {
            prefix++;
        }
        if (prefix < locked.size()) {
            log.debugf("Chain tail of aggregate %s cut from %s to %s event(s): a row in between is "
                    + "locked by another transaction.", head.aggregateId(), locked.size(), prefix);
        }
        return locked.subList(0, prefix);
    }

    private List<String> queryChainTail(Connection conn, String sql, ChainHead head, int limit) throws SQLException {
        List<String> ids = new ArrayList<>();
        try (PreparedStatement ps = conn.prepareStatement(sql)) {
            ps.setString(1, head.aggregateId());
            ps.setLong(2, head.seq());
            ps.setInt(3, limit);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    ids.add(rs.getString("id"));
                }
            }
        }
        return ids;
    }

    @Override
    public List<OutboxEvent> findFailedEvents(int batchSize, int maxRetryCount) {
        return claimEvents(
                batchSize,
                conn -> {
                    Timestamp now = Timestamp.from(Instant.now());
                    if (isPostgres(conn)) {
                        PreparedStatement ps = conn.prepareStatement(pgLockFailedSql);
                        ps.setInt(1, maxRetryCount);
                        ps.setTimestamp(2, now, utcCalendar());
                        ps.setInt(3, batchSize);
                        return ps;
                    }
                    PreparedStatement ps = conn.prepareStatement(lockFailedSql);
                    ps.setInt(1, maxRetryCount);
                    ps.setTimestamp(2, now, utcCalendar());
                    ps.setInt(3, maxRetryCount);
                    ps.setTimestamp(4, now, utcCalendar());
                    ps.setInt(5, batchSize);
                    return ps;
                },
                (conn, ids) -> ids,
                (conn, ids, lease) -> {
                    PreparedStatement ps = conn.prepareStatement(
                            withIdList(OutboxSql.CLAIM_FAILED_SQL_PREFIX, ids.size()));
                    ps.setTimestamp(1, lease, utcCalendar());
                    ps.setString(2, instanceId);
                    ps.setInt(3, maxRetryCount);
                    bindIds(ps, 4, ids);
                    return ps;
                }
        );
    }

    @Override
    public void update(OutboxEvent event) {
        int updated = executeUpdate(OutboxSql.UPDATE_SQL, "Failed to update outbox event: " + event.getId(),
                ps -> bindUpdate(ps, event));

        if (updated == 0) {
            warnUpdateSkipped(event);
        }
    }

    /**
     * {@link #update(OutboxEvent)} as one JDBC batch. A row reclaimed by another instance is
     * skipped with a warning, without affecting the others.
     */
    @Override
    public void updateAll(List<OutboxEvent> events) {
        if (events.isEmpty()) return;

        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(OutboxSql.UPDATE_SQL)) {

            for (OutboxEvent event : events) {
                bindUpdate(ps, event);
                ps.addBatch();
            }
            int[] counts = ps.executeBatch();

            // Only an explicit 0 means "guard didn't match"; drivers may legitimately report
            // Statement.SUCCESS_NO_INFO (-2) for a row they did update.
            for (int i = 0; i < counts.length && i < events.size(); i++) {
                if (counts[i] == 0) {
                    warnUpdateSkipped(events.get(i));
                }
            }
        } catch (SQLException e) {
            throw new OutboxPersistenceException(
                    "Failed to batch-update " + events.size() + " outbox event(s)", e, isTransactionConflict(e));
        }
    }

    private void bindUpdate(PreparedStatement ps, OutboxEvent event) throws SQLException {
        ps.setString(1, event.getStatus().name());
        ps.setInt(2, event.getRetryCount());
        ps.setString(3, event.getLastError());
        setUtcTimestamp(ps, 4, event.getPublishedAt());
        setUtcTimestamp(ps, 5, event.getNextRetryAt());
        ps.setString(6, event.getId());
        ps.setString(7, instanceId);
    }

    private void warnUpdateSkipped(OutboxEvent event) {
        log.warnf("Outbox event update skipped: lease no longer owned by this instance "
                        + "(id=%s, attemptedStatus=%s, instanceId=%s). The event was likely "
                        + "reclaimed by another instance after a stale-lock recovery.",
                event.getId(), event.getStatus(), instanceId);
    }

    @Override
    public boolean requeueDeadEvent(String id) {
        int updated = executeUpdate(OutboxSql.REQUEUE_DEAD_SQL, "Failed to requeue dead outbox event: " + id,
                ps -> ps.setString(1, id));
        return updated > 0;
    }

    @Override
    public List<OutboxEvent> findByStatus(OutboxEventStatus status, int offset, int limit) {
        if (limit < 1) {
            throw new IllegalArgumentException("limit must be at least 1, but was: " + limit);
        }
        String sql = status == OutboxEventStatus.FAILED
                ? OutboxSql.SELECT_FAILED_PAGE_SQL : OutboxSql.SELECT_BY_STATUS_PAGE_SQL;
        List<OutboxEvent> events = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {

            ps.setString(1, status.name());
            ps.setInt(2, limit);
            ps.setInt(3, Math.max(0, offset));
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    events.add(mapRow(rs));
                }
            }
        } catch (SQLException e) {
            throw new OutboxPersistenceException("Failed to load " + status + " outbox events", e);
        }
        return events;
    }

    @Override
    public long countByStatus(OutboxEventStatus status) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(OutboxSql.COUNT_BY_STATUS_SQL)) {

            ps.setString(1, status.name());
            try (ResultSet rs = ps.executeQuery()) {
                return rs.next() ? rs.getLong(1) : 0;
            }
        } catch (SQLException e) {
            throw new OutboxPersistenceException("Failed to count outbox events by status", e);
        }
    }

    @Override
    public OutboxBacklogStats currentBacklogStats() {
        long pending = 0;
        long failed = 0;
        long dead = 0;
        long blockedAggregates = 0;
        long blockedPending = 0;
        Instant oldestPendingCreatedAt = null;

        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(OutboxSql.BACKLOG_STATS_SQL);
             ResultSet rs = ps.executeQuery();
             PreparedStatement blockedPs = conn.prepareStatement(
                     isPostgres(conn) ? pgBlockedBacklogSql : blockedBacklogSql);
             ResultSet blockedRs = blockedPs.executeQuery()) {

            if (blockedRs.next()) {
                blockedAggregates = blockedRs.getLong("blocked_aggregates");
                blockedPending = blockedRs.getLong("blocked_pending");
            }
            while (rs.next()) {
                String status = rs.getString("status");
                long count = rs.getLong("cnt");
                switch (status) {
                    case "PENDING" -> {
                        pending = count;
                        Timestamp oldest = rs.getTimestamp("oldest_created_at", utcCalendar());
                        oldestPendingCreatedAt = oldest != null ? oldest.toInstant() : null;
                    }
                    case "FAILED" -> failed = count;
                    case "DEAD" -> dead = count;
                    default -> { }
                }
            }
        } catch (SQLException e) {
            throw new OutboxPersistenceException("Failed to compute outbox backlog stats", e);
        }

        long oldestPendingAgeSeconds = oldestPendingCreatedAt != null
                ? Math.max(0, Duration.between(oldestPendingCreatedAt, Instant.now()).getSeconds())
                : 0;
        return new OutboxBacklogStats(pending, failed, dead, oldestPendingAgeSeconds, blockedAggregates,
                blockedPending);
    }

    @Override
    public int deletePublishedOlderThan(Duration olderThan, int batchSize) {
        return deleteOlderThan(OutboxSql.DELETE_PUBLISHED_BATCH_SQL, olderThan, batchSize,
                "Failed to delete published outbox events");
    }

    @Override
    public int deleteDeadOlderThan(Duration olderThan, int batchSize) {
        return deleteOlderThan(OutboxSql.DELETE_DEAD_BATCH_SQL, olderThan, batchSize,
                "Failed to delete dead outbox events");
    }

    private int deleteOlderThan(String sql, Duration olderThan, int batchSize, String errorMessage) {
        Instant cutoff = Instant.now().minus(olderThan);
        return executeUpdate(sql, errorMessage, ps -> {
            ps.setTimestamp(1, Timestamp.from(cutoff), utcCalendar());
            ps.setInt(2, batchSize);
        });
    }

    @Override
    public long recoverStaleLocks() {
        int recovered = 0;
        try (Connection conn = dataSource.getConnection()) {
            List<String> expired = new ArrayList<>();
            try (PreparedStatement lock = conn.prepareStatement(OutboxSql.LOCK_STALE_LOCKS_SQL)) {
                lock.setTimestamp(1, Timestamp.from(Instant.now()), utcCalendar());
                try (ResultSet rs = lock.executeQuery()) {
                    while (rs.next()) {
                        expired.add(rs.getString(1));
                    }
                }
            }
            if (!expired.isEmpty()) {
                try (PreparedStatement reset = conn.prepareStatement(
                        withIdList(OutboxSql.RECOVER_STALE_LOCKS_SQL_PREFIX, expired.size()))) {
                    bindIds(reset, 1, expired);
                    recovered = reset.executeUpdate();
                }
            }
        } catch (SQLException e) {
            throw new OutboxPersistenceException("Failed to recover stale outbox locks", e, isTransactionConflict(e));
        }

        if (recovered > 0) {
            log.warnf("Recovered %s stale-locked outbox event(s) back to PENDING (instanceId=%s).",
                    recovered, instanceId);
        }
        return recovered;
    }

    @Override
    public long releaseStaleLocks() {
        int released = executeUpdate(OutboxSql.RELEASE_STALE_LOCKS_SQL, "Failed to release stale outbox locks",
                ps -> ps.setString(1, instanceId));

        if (released > 0) {
            log.warnf("Released %s locked outbox event(s) back to PENDING (instanceId=%s).",
                    released, instanceId);
        }
        return released;
    }

    /**
     * Creates the table and its indexes if missing. Not part of {@link OutboxRepository}: it runs
     * once at startup, outside any application transaction. A failure to create an index is only
     * logged, as instances can race on it at first startup.
     *
     * @throws OutboxPersistenceException if the table could not be created
     */
    public void createTableIfNotExists() {
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement()) {

            OutboxSql.Dialect dialect = dialect(conn);
            stmt.execute(OutboxSql.createTableSql(dialect));
            createIndexIfMissing(conn, "idx_outbox_status_created", OutboxSql.CREATE_INDEX_SQL);
            createIndexIfMissing(conn, "idx_outbox_published_at", OutboxSql.CREATE_PUBLISHED_AT_INDEX_SQL);
            createIndexIfMissing(conn, "idx_outbox_status_next_retry_at", OutboxSql.CREATE_NEXT_RETRY_AT_INDEX_SQL);
            createIndexIfMissing(conn, "idx_outbox_status_locked_until", OutboxSql.CREATE_LOCKED_UNTIL_INDEX_SQL);
            createIndexIfMissing(conn, "idx_outbox_aggregate_seq", OutboxSql.CREATE_AGGREGATE_SEQ_INDEX_SQL);
            log.infof("Outbox JDBC table initialized (instanceId=%s).", instanceId);

        } catch (SQLException e) {
            throw new OutboxPersistenceException("Failed to create outbox table", e);
        }
    }

    /**
     * Warns when MySQL/MariaDB runs at {@code REPEATABLE READ} or {@code SERIALIZABLE}: the claim's
     * locking reads then take gap locks that deadlock with concurrent outbox {@code INSERT}s, which
     * fails business transactions in {@code publish}. The outbox itself stays correct.
     */
    public void warnIfGapLockingIsolation() {
        try (Connection conn = dataSource.getConnection()) {
            if (dialect(conn) != OutboxSql.Dialect.MYSQL) return;
            int isolation = conn.getTransactionIsolation();
            if (isolation == Connection.TRANSACTION_REPEATABLE_READ
                    || isolation == Connection.TRANSACTION_SERIALIZABLE) {
                log.warnf("The outbox datasource runs at %s on %s: the outbox claims' locking reads take gap "
                                + "locks there, which deadlock with concurrent outbox inserts (your business "
                                + "transactions fail with \"Deadlock found\"). Set "
                                + "quarkus.datasource.jdbc.transaction-isolation-level=read-committed.",
                        isolation == Connection.TRANSACTION_SERIALIZABLE ? "SERIALIZABLE" : "REPEATABLE READ",
                        conn.getMetaData().getDatabaseProductName());
            }
        } catch (SQLException e) {
            log.debugf(e, "Could not check the outbox datasource's transaction isolation level");
        }
    }

    // Through the metadata, as MySQL has no CREATE INDEX IF NOT EXISTS. On PostgreSQL in the current
    // schema, the one unqualified statements write to: another schema's outbox_events table must
    // not answer for this one.
    private void createIndexIfMissing(Connection conn, String indexName, String createIndexSql) throws SQLException {
        String schema = isPostgres(conn) ? conn.getSchema() : null;
        try (ResultSet rs = conn.getMetaData().getIndexInfo(conn.getCatalog(), schema, "outbox_events", false, false)) {
            while (rs.next()) {
                if (indexName.equalsIgnoreCase(rs.getString("INDEX_NAME"))) {
                    return;
                }
            }
        }
        try (Statement stmt = conn.createStatement()) {
            stmt.execute(createIndexSql);
        } catch (SQLException ex) {
            log.warnf("Failed to create index %s on outbox_events (may already exist from a "
                    + "concurrent startup, or the schema is Flyway/Liquibase-managed): %s",
                    indexName, ex.getMessage());
        }
    }

    // SQLState class 40: a deadlock or serialization failure, rolled back whole by the database.
    private static boolean isTransactionConflict(SQLException e) {
        for (SQLException next = e; next != null; next = next.getNextException()) {
            if (next instanceof SQLTransactionRollbackException
                    || next.getSQLState() != null && next.getSQLState().startsWith("40")) {
                return true;
            }
        }
        return false;
    }

    private boolean isPostgres(Connection conn) throws SQLException {
        return dialect(conn) == OutboxSql.Dialect.POSTGRESQL;
    }

    // The heads of a portable PENDING claim, minus those a fresh read shows not to be their
    // aggregate's head (see OutboxSql.RECHECK_HEADS_TEMPLATE). Dropped heads stay PENDING.
    private List<String> withoutOvertakingHeads(Connection conn, List<String> headIds) throws SQLException {
        if (headIds.isEmpty() || isPostgres(conn)) return headIds;
        Set<String> overtaking = new HashSet<>();
        try (PreparedStatement ps = conn.prepareStatement(withIdList(recheckHeadsSqlPrefix, headIds.size()))) {
            bindIds(ps, 1, headIds);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    overtaking.add(rs.getString(1));
                }
            }
        }
        if (overtaking.isEmpty()) return headIds;
        log.debugf("Dropped %s claimed event(s) whose aggregate has an earlier or in-flight event: "
                + "it committed while the claim was running.", overtaking.size());
        return headIds.stream().filter(id -> !overtaking.contains(id)).toList();
    }

    // Cached from the first connection, so that creating this bean needs no live database.
    private OutboxSql.Dialect dialect(Connection conn) throws SQLException {
        OutboxSql.Dialect known = dialect;
        if (known == null) {
            String product = conn.getMetaData().getDatabaseProductName().toLowerCase(Locale.ROOT);
            if (product.contains("postgresql")) {
                known = OutboxSql.Dialect.POSTGRESQL;
            } else if (product.contains("mysql") || product.contains("mariadb")) {
                known = OutboxSql.Dialect.MYSQL;
            } else {
                known = OutboxSql.Dialect.OTHER;
            }
            dialect = known;
        }
        return known;
    }

    @FunctionalInterface
    private interface LockStatementBuilder {
        PreparedStatement build(Connection conn) throws SQLException;
    }

    @FunctionalInterface
    private interface LockedIdsFilter {
        List<String> filter(Connection conn, List<String> lockedIds) throws SQLException;
    }

    @FunctionalInterface
    private interface ClaimStatementBuilder {
        PreparedStatement build(Connection conn, List<String> ids, Timestamp lease) throws SQLException;
    }

    /**
     * Must never touch autocommit, commit or rollback: it runs in the {@code @Transactional}
     * {@code OutboxProcessingTransactions.claimBatch()}, so the connection is enlisted in the JTA
     * transaction, which also holds the {@code FOR UPDATE} locks until it ends.
     */
    private List<OutboxEvent> claimEvents(int batchSize,
                                          LockStatementBuilder lockBuilder,
                                          LockedIdsFilter lockedIdsFilter,
                                          ClaimStatementBuilder claimBuilder) {
        if (batchSize <= 0) return List.of();

        List<String> claimedIds = new ArrayList<>();
        Timestamp leaseExpiry = Timestamp.from(Instant.now().plus(leaseDuration));

        try (Connection conn = dataSource.getConnection()) {

            try (PreparedStatement lockPs = lockBuilder.build(conn);
                 ResultSet rs = lockPs.executeQuery()) {
                while (rs.next()) {
                    claimedIds.add(rs.getString("id"));
                }
            }

            claimedIds = lockedIdsFilter.filter(conn, claimedIds);
            if (claimedIds.isEmpty()) {
                return List.of();
            }

            try (PreparedStatement claimPs = claimBuilder.build(conn, claimedIds, leaseExpiry)) {
                claimPs.executeUpdate();
            }

            log.debugf("Claimed %s event(s) for processing (instanceId=%s).",
                    claimedIds.size(), instanceId);

        } catch (SQLException e) {
            // Unchecked, so that the transaction rolls back and releases the row locks.
            throw new OutboxPersistenceException("Failed to claim outbox events", e, isTransactionConflict(e));
        }

        return loadByIds(claimedIds);
    }

    // IN (...) doesn't keep order, and a chain is published in the order returned here.
    private List<OutboxEvent> loadByIds(List<String> ids) {
        if (ids.isEmpty()) return List.of();

        String sql = withIdList(OutboxSql.SELECT_BY_IDS_PREFIX, ids.size()) + OutboxSql.ORDER_BY_SEQ_SUFFIX;

        List<OutboxEvent> events = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {

            bindIds(ps, 1, ids);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    events.add(mapRow(rs));
                }
            }

        } catch (SQLException e) {
            throw new OutboxPersistenceException("Failed to load outbox events by IDs", e);
        }
        return events;
    }

    // Completes an OutboxSql *_PREFIX statement (which ends in an open "id IN (") with exactly
    // idCount placeholders; bindIds() then fills them.
    private static String withIdList(String sqlPrefix, int idCount) {
        String placeholders = "?,".repeat(idCount);
        return sqlPrefix + placeholders.substring(0, placeholders.length() - 1) + ")";
    }

    private static void bindIds(PreparedStatement ps, int firstParamIndex, List<String> ids) throws SQLException {
        for (int i = 0; i < ids.size(); i++) {
            ps.setString(firstParamIndex + i, ids.get(i));
        }
    }

    private OutboxEvent mapRow(ResultSet rs) throws SQLException {
        Timestamp publishedAt = rs.getTimestamp("published_at", utcCalendar());
        Timestamp nextRetryAt = rs.getTimestamp("next_retry_at", utcCalendar());
        return OutboxEvent.builder()
                .id(rs.getString("id"))
                .eventType(rs.getString("event_type"))
                .aggregateType(rs.getString("aggregate_type"))
                .aggregateId(rs.getString("aggregate_id"))
                .payload(rs.getString("payload"))
                .headers(headersSerializer.deserialize(rs.getString("headers")))
                .status(OutboxEventStatus.valueOf(rs.getString("status")))
                .retryCount(rs.getInt("retry_count"))
                .lastError(rs.getString("last_error"))
                .createdAt(rs.getTimestamp("created_at", utcCalendar()).toInstant())
                .publishedAt(publishedAt != null ? publishedAt.toInstant() : null)
                .nextRetryAt(nextRetryAt != null ? nextRetryAt.toInstant() : null)
                .build();
    }

    // Every timestamp goes through a UTC Calendar: DATETIME(3) columns have no time zone, so
    // instances in different zones would disagree on expiry by hours. A new one per call, because
    // drivers may mutate it.
    private static final TimeZone UTC = TimeZone.getTimeZone("UTC");

    private static Calendar utcCalendar() {
        return Calendar.getInstance(UTC);
    }

    // Null through setNull(): the MariaDB driver throws on a null value with a Calendar.
    private static void setUtcTimestamp(PreparedStatement ps, int index, Instant value) throws SQLException {
        if (value == null) {
            ps.setNull(index, Types.TIMESTAMP);
        } else {
            ps.setTimestamp(index, Timestamp.from(value), utcCalendar());
        }
    }
}
