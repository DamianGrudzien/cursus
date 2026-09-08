package io.github.damiangrudzien.outbox.jdbc;

import io.agroal.api.AgroalDataSource;
import io.github.damiangrudzien.outbox.core.config.OutboxConfig;
import io.github.damiangrudzien.outbox.core.model.OutboxEvent;
import io.github.damiangrudzien.outbox.core.model.OutboxEventStatus;
import io.github.damiangrudzien.outbox.core.serialization.OutboxHeadersSerializer;
import io.github.damiangrudzien.outbox.core.spi.OutboxPersistenceException;
import io.github.damiangrudzien.outbox.core.spi.OutboxRepository;
import io.github.damiangrudzien.outbox.core.spi.StaleLockRecoverable;
import io.github.damiangrudzien.outbox.core.spi.StaleLockRelease;
import io.quarkus.arc.properties.IfBuildProperty;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.UUID;

/**
 * JDBC-based implementation of {@link OutboxRepository} safe for multi-instance deployments,
 * targeting PostgreSQL, MySQL and MariaDB through an injected {@link AgroalDataSource}. Also
 * implements the optional {@link StaleLockRecoverable} and {@link StaleLockRelease} SPIs, since
 * this repository's multi-instance safety is built on lease-based locking.
 *
 * <h2>Multi-instance safety mechanisms</h2>
 * <ol>
 *   <li><b>Pessimistic locking</b> — {@code SELECT ... FOR UPDATE SKIP LOCKED} ensures that
 *       two instances never pick the same row. One instance locks the row; the other skips it.
 *       The same lock statements also carry {@code NOT EXISTS} / earliest-per-aggregate
 *       predicates so that a claimed batch never contains two events with the same
 *       {@code aggregate_id}, which is what lets {@code OutboxProcessor} preserve per-aggregate
 *       delivery order — the documented tradeoff is that throughput per aggregate is capped at
 *       one event per polling cycle, regardless of {@code batch-size}.</li>
 *   <li><b>Lease / PROCESSING status</b> — after claiming a batch, rows are immediately
 *       set to {@code PROCESSING} with {@code locked_until = NOW() + lease_duration} and
 *       {@code locked_by = <instance-uuid>}.</li>
 *   <li><b>Crash recovery</b> — {@link #recoverStaleLocks()} resets rows stuck in
 *       {@code PROCESSING} whose {@code locked_until} has passed back to {@code PENDING},
 *       regardless of which instance held the lease.</li>
 *   <li><b>Graceful shutdown</b> — {@link #releaseStaleLocks()} resets only this instance's own
 *       currently-held, not-yet-expired leases back to {@code PENDING} immediately, so another
 *       instance doesn't have to wait out the full lease duration to pick up the work.</li>
 * </ol>
 *
 * <h2>Header serialization</h2>
 * The {@code headers} {@code TEXT} column is populated by the injected
 * {@link OutboxHeadersSerializer} (JSON, e.g.
 * {@code {"X-Correlation-Id":"abc","Authorization":"Bearer xyz"}}, with the legacy
 * {@code key=value;} format still readable on read for backwards compatibility).
 *
 * <h2>Required schema</h2>
 * <pre>
 * CREATE TABLE outbox_events (
 *     id             VARCHAR(36)   PRIMARY KEY,
 *     event_type     VARCHAR(255)  NOT NULL,
 *     aggregate_type VARCHAR(255)  NOT NULL,
 *     aggregate_id   VARCHAR(255)  NOT NULL,
 *     payload        TEXT          NOT NULL,
 *     headers        TEXT,
 *     status         VARCHAR(20)   NOT NULL DEFAULT 'PENDING',
 *     retry_count    INT           NOT NULL DEFAULT 0,
 *     last_error     TEXT,
 *     created_at     TIMESTAMP(3)  NOT NULL,
 *     published_at   TIMESTAMP(3),
 *     locked_until   TIMESTAMP(3),
 *     locked_by      VARCHAR(255),
 *     next_retry_at  TIMESTAMP(3)
 * );
 * CREATE INDEX idx_outbox_status_created ON outbox_events(status, created_at);
 * </pre>
 * Also expressed as versioned Flyway/Liquibase scripts under
 * {@code quarkus-outbox-jdbc/src/main/resources/db}, for consumers who set
 * {@code outbox.jdbc.auto-create-table=false} and manage the schema themselves — see the note
 * on {@code CREATE_TABLE_SQL} before changing this DDL.
 *
 * <h2>Configuration</h2>
 * <pre>
 * outbox.jdbc.auto-create-table=true
 * outbox.jdbc.lease-duration-seconds=30
 * </pre>
 */
@Slf4j
@ApplicationScoped
@IfBuildProperty(name = "outbox.repository.type", stringValue = "jdbc", enableIfMissing = true)
public class JdbcOutboxRepository implements OutboxRepository, StaleLockRecoverable, StaleLockRelease {

    // -------------------------------------------------------------------------
    // SQL
    // -------------------------------------------------------------------------

    private static final String INSERT_SQL = """
            INSERT INTO outbox_events
                (id, event_type, aggregate_type, aggregate_id, payload, headers,
                 status, retry_count, last_error, created_at, published_at,
                 locked_until, locked_by)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    // The NOT EXISTS / earliest-per-aggregate predicates below guarantee that at most one
    // event per aggregate_id is ever claimable cluster-wide at a time: NOT EXISTS blocks an
    // aggregate that already has an event PROCESSING (possibly on another instance) or FAILED
    // (still waiting for its retry — otherwise a newer PENDING event of the same aggregate
    // could jump ahead of it, reordering delivery), and the "o.id = earliest eligible id"
    // check stops a single instance from claiming more than one PENDING/FAILED row of the same
    // aggregate in the very same batch. This matches on the earliest row's id (via
    // ORDER BY created_at, id LIMIT 1), not on created_at's value directly: two events for the
    // same aggregate can legitimately share the same created_at (e.g. inserted within the same
    // millisecond, or coarser — MySQL's plain TIMESTAMP/DATETIME truncate to whole seconds
    // without an explicit fractional-seconds precision), and matching by value would let both
    // satisfy the predicate and be claimed together, violating the one-per-aggregate guarantee.
    // "id ASC" as the tie-breaker doesn't need to reflect true insertion order — ties are, by
    // definition, indistinguishable at the clock's resolution — it only needs to pick exactly
    // one row deterministically. Window functions (ROW_NUMBER() OVER ...) would express this
    // more naturally but PostgreSQL rejects them combined with FOR UPDATE in the same query, so
    // this uses correlated subqueries instead.
    private static final String LOCK_PENDING_SQL = """
            SELECT id FROM outbox_events o
            WHERE status = 'PENDING'
              AND NOT EXISTS (
                  SELECT 1 FROM outbox_events e2
                  WHERE e2.aggregate_id = o.aggregate_id
                    AND e2.status IN ('PROCESSING', 'FAILED')
              )
              AND o.id = (
                  SELECT e3.id FROM outbox_events e3
                  WHERE e3.aggregate_id = o.aggregate_id
                    AND e3.status = 'PENDING'
                  ORDER BY e3.created_at ASC, e3.id ASC
                  LIMIT 1
              )
            ORDER BY created_at ASC
            LIMIT ?
            FOR UPDATE SKIP LOCKED
            """;

    private static final String LOCK_FAILED_SQL = """
            SELECT id FROM outbox_events o
            WHERE status = 'FAILED'
              AND retry_count < ?
              AND next_retry_at <= ?
              AND NOT EXISTS (
                  SELECT 1 FROM outbox_events e2
                  WHERE e2.aggregate_id = o.aggregate_id
                    AND e2.status = 'PROCESSING'
              )
              AND o.id = (
                  SELECT e3.id FROM outbox_events e3
                  WHERE e3.aggregate_id = o.aggregate_id
                    AND e3.status = 'FAILED'
                    AND e3.retry_count < ?
                    AND e3.next_retry_at <= ?
                  ORDER BY e3.created_at ASC, e3.id ASC
                  LIMIT 1
              )
            ORDER BY created_at ASC
            LIMIT ?
            FOR UPDATE SKIP LOCKED
            """;

    // Claiming binds the same lease/instanceId (and, for FAILED, maxRetryCount) to every row of
    // the batch, so all claimed ids are set to PROCESSING in a single UPDATE ... WHERE id IN (...)
    // rather than one round trip per row — built dynamically in claimEvents() since the number
    // of ids varies per cycle (see SELECT_BY_IDS_PREFIX/loadByIds() for the same pattern). The
    // "AND status = '...'" guard is defense in depth, not load-bearing: these ids were already
    // locked by this same transaction's FOR UPDATE SKIP LOCKED, so no other transaction could
    // have changed their status in between.
    private static final String CLAIM_PENDING_SQL_PREFIX = """
            UPDATE outbox_events
            SET status       = 'PROCESSING',
                locked_until = ?,
                locked_by    = ?
            WHERE status = 'PENDING'
              AND id IN (
            """;

    private static final String CLAIM_FAILED_SQL_PREFIX = """
            UPDATE outbox_events
            SET status       = 'PROCESSING',
                locked_until = ?,
                locked_by    = ?
            WHERE status = 'FAILED'
              AND retry_count < ?
              AND id IN (
            """;

    private static final String SELECT_BY_IDS_PREFIX = "SELECT * FROM outbox_events WHERE id IN (";

    private static final String ORDER_BY_CREATED_AT_SUFFIX = " ORDER BY created_at ASC";

    // The "locked_by" guard is load-bearing: without it, an instance whose lease expired
    // mid-publish (slow broker, GC pause) could finish AFTER recoverStaleLocks() already
    // reset the row to PENDING and a DIFFERENT instance re-claimed and published it — and
    // this UPDATE would then silently clobber that other instance's result (e.g. stomp a
    // fresh PUBLISHED/PROCESSING back to FAILED). "locked_by = ?" blocks exactly that: once
    // another instance has re-claimed the row, locked_by is its id, not ours, so our stale
    // update becomes a no-op instead of a lost update. "OR locked_by IS NULL" is kept
    // permissive for rows nobody currently holds a lease on — e.g. a row whose lease was
    // recovered but not yet re-claimed by anyone, or one updated without ever going through
    // the claim flow (as some tests do) — since there is no other instance's result to
    // protect in that case.
    private static final String UPDATE_SQL = """
            UPDATE outbox_events
            SET status       = ?,
                retry_count  = ?,
                last_error   = ?,
                published_at = ?,
                locked_until = NULL,
                locked_by    = NULL,
                next_retry_at = ?
            WHERE id = ?
              AND (locked_by = ? OR locked_by IS NULL)
            """;

    private static final String DELETE_PUBLISHED_SQL = """
            DELETE FROM outbox_events
            WHERE status = 'PUBLISHED'
              AND published_at < ?
            """;

    private static final String DELETE_DEAD_SQL = """
            DELETE FROM outbox_events
            WHERE status = 'DEAD'
              AND created_at < ?
            """;

    private static final String RECOVER_STALE_LOCKS_SQL = """
            UPDATE outbox_events
            SET status       = 'PENDING',
                locked_until = NULL,
                locked_by    = NULL
            WHERE status = 'PROCESSING'
              AND locked_until < ?
            """;

    private static final String RELEASE_STALE_LOCKS_SQL = """
            UPDATE outbox_events
            SET status       = 'PENDING',
                locked_until = NULL,
                locked_by    = NULL
            WHERE status = 'PROCESSING'
              AND locked_by = ?
            """;

    // -------------------------------------------------------------------------
    // DDL
    // -------------------------------------------------------------------------

    // Keep this in sync with the Flyway/Liquibase scripts under
    // quarkus-outbox-jdbc/src/main/resources/db (both PostgreSQL and MySQL) — those are the
    // schema definition for consumers who disable outbox.jdbc.auto-create-table, and must not
    // drift from what this auto-create path produces.
    //
    // TIMESTAMP(3), not a bare TIMESTAMP: PostgreSQL's plain TIMESTAMP already defaults to
    // microsecond precision, but MySQL/MariaDB's TIMESTAMP/DATETIME truncate to whole seconds
    // without an explicit fractional-seconds precision (the MySQL Flyway migration under
    // db/flyway/mysql already uses DATETIME(3) for exactly this reason). Losing sub-second
    // precision on created_at lets two same-aggregate events inserted within the same second
    // collide, which LOCK_PENDING_SQL/LOCK_FAILED_SQL's id-based tie-break tolerates for
    // correctness (never claims both), but coarser timestamps still mean more frequent, needless
    // ties. TIMESTAMP(p) is valid, portable syntax on both PostgreSQL and MySQL 8.0+/MariaDB
    // 10.6+ (the minimum versions this repository already requires for FOR UPDATE SKIP LOCKED).
    private static final String CREATE_TABLE_SQL = """
            CREATE TABLE IF NOT EXISTS outbox_events (
                id             VARCHAR(36)     PRIMARY KEY,
                event_type     VARCHAR(255)    NOT NULL,
                aggregate_type VARCHAR(255)    NOT NULL,
                aggregate_id   VARCHAR(255)    NOT NULL,
                payload        TEXT            NOT NULL,
                headers        TEXT,
                status         VARCHAR(20)     NOT NULL DEFAULT 'PENDING',
                retry_count    INT             NOT NULL DEFAULT 0,
                last_error     TEXT,
                created_at     TIMESTAMP(3)    NOT NULL,
                published_at   TIMESTAMP(3),
                locked_until   TIMESTAMP(3),
                locked_by      VARCHAR(255),
                next_retry_at  TIMESTAMP(3)
            )
            """;

    private static final String CREATE_INDEX_SQL = """
            CREATE INDEX IF NOT EXISTS idx_outbox_status_created
            ON outbox_events(status, created_at)
            """;

    // Supports the NOT EXISTS / earliest-per-aggregate correlated subqueries in
    // LOCK_PENDING_SQL / LOCK_FAILED_SQL.
    private static final String CREATE_AGGREGATE_INDEX_SQL = """
            CREATE INDEX IF NOT EXISTS idx_outbox_aggregate_status
            ON outbox_events(aggregate_id, status)
            """;

    // -------------------------------------------------------------------------
    // Fields
    // -------------------------------------------------------------------------

    private final String instanceId = UUID.randomUUID().toString();

    private final int leaseDurationSeconds;

    private final AgroalDataSource dataSource;
    private final OutboxHeadersSerializer headersSerializer;

    @Inject
    public JdbcOutboxRepository(AgroalDataSource dataSource,
                                OutboxHeadersSerializer headersSerializer,
                                OutboxConfig config) {
        this.dataSource = dataSource;
        this.headersSerializer = headersSerializer;
        this.leaseDurationSeconds = config.jdbc().leaseDurationSeconds();
    }

    // -------------------------------------------------------------------------
    // OutboxRepository implementation
    // -------------------------------------------------------------------------

    @Override
    public void save(OutboxEvent event) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(INSERT_SQL)) {

            ps.setString(1, event.getId());
            ps.setString(2, event.getEventType());
            ps.setString(3, event.getAggregateType());
            ps.setString(4, event.getAggregateId());
            ps.setString(5, event.getPayload());
            ps.setString(6, headersSerializer.serialize(event.getHeaders()));
            ps.setString(7, event.getStatus().name());
            ps.setInt(8, event.getRetryCount());
            ps.setString(9, event.getLastError());
            ps.setTimestamp(10, Timestamp.from(event.getCreatedAt()));
            ps.setTimestamp(11, null);
            ps.setTimestamp(12, null);
            ps.setString(13, null);
            ps.executeUpdate();

        } catch (SQLException e) {
            throw new OutboxPersistenceException("Failed to save outbox event: " + event.getId(), e);
        }
    }

    @Override
    public List<OutboxEvent> findPendingEvents(int batchSize) {
        return claimEvents(
                batchSize,
                conn -> {
                    PreparedStatement ps = conn.prepareStatement(LOCK_PENDING_SQL);
                    ps.setInt(1, batchSize);
                    return ps;
                },
                (conn, ids, lease) -> {
                    PreparedStatement ps = conn.prepareStatement(claimSql(CLAIM_PENDING_SQL_PREFIX, ids.size()));
                    ps.setTimestamp(1, lease);
                    ps.setString(2, instanceId);
                    bindIds(ps, 3, ids);
                    return ps;
                }
        );
    }

    @Override
    public List<OutboxEvent> findFailedEvents(int batchSize, int maxRetryCount) {
        return claimEvents(
                batchSize,
                conn -> {
                    PreparedStatement ps = conn.prepareStatement(LOCK_FAILED_SQL);
                    Timestamp now = Timestamp.from(Instant.now());
                    ps.setInt(1, maxRetryCount);
                    ps.setTimestamp(2, now);
                    ps.setInt(3, maxRetryCount);
                    ps.setTimestamp(4, now);
                    ps.setInt(5, batchSize);
                    return ps;
                },
                (conn, ids, lease) -> {
                    PreparedStatement ps = conn.prepareStatement(claimSql(CLAIM_FAILED_SQL_PREFIX, ids.size()));
                    ps.setTimestamp(1, lease);
                    ps.setString(2, instanceId);
                    ps.setInt(3, maxRetryCount);
                    bindIds(ps, 4, ids);
                    return ps;
                }
        );
    }

    @Override
    public void update(OutboxEvent event) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(UPDATE_SQL)) {

            ps.setString(1, event.getStatus().name());
            ps.setInt(2, event.getRetryCount());
            ps.setString(3, event.getLastError());
            ps.setTimestamp(4, event.getPublishedAt() != null
                    ? Timestamp.from(event.getPublishedAt()) : null);
            ps.setTimestamp(5, event.getNextRetryAt() != null
                    ? Timestamp.from(event.getNextRetryAt()) : null);
            ps.setString(6, event.getId());
            ps.setString(7, instanceId);
            int updated = ps.executeUpdate();

            if (updated == 0) {
                log.warn("Outbox event update skipped: lease no longer owned by this instance " +
                                "(id={}, attemptedStatus={}, instanceId={}). The event was likely " +
                                "reclaimed by another instance after a stale-lock recovery.",
                        event.getId(), event.getStatus(), instanceId);
            }

        } catch (SQLException e) {
            throw new OutboxPersistenceException("Failed to update outbox event: " + event.getId(), e);
        }
    }

    @Override
    public int deletePublishedOlderThan(int olderThanDays) {
        Instant cutoff = Instant.now().minusSeconds((long) olderThanDays * 86400);
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(DELETE_PUBLISHED_SQL)) {

            ps.setTimestamp(1, Timestamp.from(cutoff));
            return ps.executeUpdate();

        } catch (SQLException e) {
            throw new OutboxPersistenceException("Failed to delete published outbox events", e);
        }
    }

    @Override
    public int deleteDeadOlderThan(int olderThanDays) {
        Instant cutoff = Instant.now().minusSeconds((long) olderThanDays * 86400);
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(DELETE_DEAD_SQL)) {

            ps.setTimestamp(1, Timestamp.from(cutoff));
            return ps.executeUpdate();

        } catch (SQLException e) {
            throw new OutboxPersistenceException("Failed to delete dead outbox events", e);
        }
    }

    @Override
    public long recoverStaleLocks() {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(RECOVER_STALE_LOCKS_SQL)) {

            ps.setTimestamp(1, Timestamp.from(Instant.now()));
            long recovered = ps.executeUpdate();
            if (recovered > 0) {
                log.warn("Recovered {} stale-locked outbox event(s) back to PENDING (instanceId={}).",
                        recovered, instanceId);
            }
            return recovered;

        } catch (SQLException e) {
            throw new OutboxPersistenceException("Failed to recover stale outbox locks", e);
        }
    }

    // -------------------------------------------------------------------------
    // Table initialization
    // -------------------------------------------------------------------------

    /**
     * Creates the {@code outbox_events} table and its indexes if they don't already exist.
     * <p>
     * Not part of {@link OutboxRepository} — this is invoked once, outside of any application
     * transaction, by {@code JdbcOutboxRecorder} at {@code @Record(RUNTIME_INIT)} for real
     * consumers (guaranteed to complete before {@code StartupEvent} fires), and by
     * {@code TestOutboxTableInitializer} for this module's own {@code @QuarkusTest}s, which
     * never load the {@code -deployment} module and so don't go through the recorder. A failure
     * to create either index is logged at debug level and otherwise swallowed rather than
     * propagated — the indexes are a performance optimization, not required for correctness, so
     * a pre-existing index (e.g. from a previous run, or a Flyway/Liquibase-managed schema)
     * should never fail startup.
     *
     * @throws OutboxPersistenceException if the table itself could not be created
     */
    public void createTableIfNotExists() {
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement()) {

            stmt.execute(CREATE_TABLE_SQL);
            try {
                stmt.execute(CREATE_INDEX_SQL);
            } catch (SQLException ex) {
                log.debug("Index may already exist: {}", ex.getMessage());
            }
            try {
                stmt.execute(CREATE_AGGREGATE_INDEX_SQL);
            } catch (SQLException ex) {
                log.debug("Index may already exist: {}", ex.getMessage());
            }
            log.info("Outbox JDBC table initialized (instanceId={}).", instanceId);

        } catch (SQLException e) {
            throw new OutboxPersistenceException("Failed to create outbox table", e);
        }
    }

    @Override
    public long releaseStaleLocks() {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(RELEASE_STALE_LOCKS_SQL)) {

            ps.setString(1, instanceId);
            long recovered = ps.executeUpdate();
            if (recovered > 0) {
                log.warn("Released {} locked outbox event(s) back to PENDING (instanceId={}).",
                        recovered, instanceId);
            }
            return recovered;

        } catch (SQLException e) {
            throw new OutboxPersistenceException("Failed to recover stale outbox locks", e);
        }
    }

    // -------------------------------------------------------------------------
    // Internal — claim logic
    // -------------------------------------------------------------------------

    @FunctionalInterface
    private interface LockStatementBuilder {
        PreparedStatement build(Connection conn) throws SQLException;
    }

    @FunctionalInterface
    private interface ClaimStatementBuilder {
        PreparedStatement build(Connection conn, List<String> ids, Timestamp lease) throws SQLException;
    }

    /**
     * IMPORTANT: this method deliberately does NOT call {@code setAutoCommit}/{@code commit}/
     * {@code rollback}. It is always invoked from {@code OutboxProcessor.processOutbox()},
     * which is annotated {@code @Transactional}. The connection returned by the Agroal
     * datasource is therefore already enlisted in the ambient JTA transaction managed by
     * Narayana — calling {@code setAutoCommit(false)} on an enlisted connection throws
     * {@code SQLException: Can't change autocommit inside a managed transaction}.
     * <p>
     * The {@code FOR UPDATE} row locks taken by the lock statement are held until the
     * surrounding JTA transaction commits or rolls back — which is exactly the behavior
     * we need for {@code SKIP LOCKED} to work correctly across concurrent instances.
     */
    private List<OutboxEvent> claimEvents(int batchSize,
                                          LockStatementBuilder lockBuilder,
                                          ClaimStatementBuilder claimBuilder) {
        if (batchSize <= 0) return List.of();

        List<String> claimedIds = new ArrayList<>();
        Timestamp leaseExpiry = Timestamp.from(Instant.now().plusSeconds(leaseDurationSeconds));

        try (Connection conn = dataSource.getConnection()) {

            try (PreparedStatement lockPs = lockBuilder.build(conn);
                 ResultSet rs = lockPs.executeQuery()) {
                while (rs.next()) {
                    claimedIds.add(rs.getString("id"));
                }
            }

            if (claimedIds.isEmpty()) {
                return List.of();
            }

            try (PreparedStatement claimPs = claimBuilder.build(conn, claimedIds, leaseExpiry)) {
                claimPs.executeUpdate();
            }

            log.debug("Claimed {} event(s) for processing (instanceId={}).",
                    claimedIds.size(), instanceId);

        } catch (SQLException e) {
            // Rethrow as unchecked so the ambient @Transactional method rolls back
            // the whole JTA transaction (releasing the row locks) automatically.
            throw new OutboxPersistenceException("Failed to claim outbox events", e);
        }

        return loadByIds(claimedIds);
    }

    // A plain "IN (...)" does not guarantee row order, so the query re-applies
    // ORDER BY created_at ASC to preserve the ordering guarantee claimEvents() promises its
    // callers even though the ids were already claimed in that order.
    private List<OutboxEvent> loadByIds(List<String> ids) {
        if (ids.isEmpty()) return List.of();

        String sql = SELECT_BY_IDS_PREFIX + inPlaceholders(ids.size()) + ")" + ORDER_BY_CREATED_AT_SUFFIX;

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

    // Completes a CLAIM_*_SQL_PREFIX (which ends in an open "id IN (") into a full statement for
    // exactly ids.size() placeholders, mirroring loadByIds()'s SELECT_BY_IDS_PREFIX pattern.
    private String claimSql(String sqlPrefix, int idCount) {
        return sqlPrefix + inPlaceholders(idCount) + ")";
    }

    private String inPlaceholders(int count) {
        String placeholders = "?,".repeat(count);
        return placeholders.substring(0, placeholders.length() - 1);
    }

    private void bindIds(PreparedStatement ps, int firstParamIndex, List<String> ids) throws SQLException {
        for (int i = 0; i < ids.size(); i++) {
            ps.setString(firstParamIndex + i, ids.get(i));
        }
    }

    // -------------------------------------------------------------------------
    // Row mapping
    // -------------------------------------------------------------------------

    private OutboxEvent mapRow(ResultSet rs) throws SQLException {
        Timestamp publishedAt = rs.getTimestamp("published_at");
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
                .createdAt(rs.getTimestamp("created_at").toInstant())
                .publishedAt(publishedAt != null ? publishedAt.toInstant() : null)
                .build();
    }
}
