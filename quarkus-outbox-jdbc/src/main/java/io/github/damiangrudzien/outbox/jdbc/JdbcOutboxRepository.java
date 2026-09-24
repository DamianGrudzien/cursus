package io.github.damiangrudzien.outbox.jdbc;

import io.agroal.api.AgroalDataSource;
import io.github.damiangrudzien.outbox.core.config.OutboxConfig;
import io.github.damiangrudzien.outbox.core.model.OutboxEvent;
import io.github.damiangrudzien.outbox.core.model.OutboxEventStatus;
import io.github.damiangrudzien.outbox.core.serialization.OutboxHeadersSerializer;
import io.github.damiangrudzien.outbox.core.spi.OutboxBacklogStats;
import io.github.damiangrudzien.outbox.core.spi.OutboxPersistenceException;
import io.github.damiangrudzien.outbox.core.spi.OutboxRepository;
import io.github.damiangrudzien.outbox.core.spi.OutboxStatsProvider;
import io.github.damiangrudzien.outbox.core.spi.StaleLockRecoverable;
import io.github.damiangrudzien.outbox.core.spi.StaleLockRelease;
import io.quarkus.arc.properties.IfBuildProperty;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import lombok.extern.slf4j.Slf4j;

import java.sql.Connection;
import java.sql.DatabaseMetaData;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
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
 * JDBC-based implementation of {@link OutboxRepository} safe for multi-instance deployments,
 * targeting PostgreSQL, MySQL and MariaDB through an injected {@link AgroalDataSource}. Also
 * implements the optional {@link StaleLockRecoverable} and {@link StaleLockRelease} SPIs, since
 * this repository's multi-instance safety is built on lease-based locking, and the optional
 * {@link OutboxStatsProvider} SPI, since a backlog snapshot here is one cheap grouped query.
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
 * {@link OutboxHeadersSerializer} (JSON, e.g. {@code {"X-Correlation-Id":"abc-123"}}, with the
 * legacy {@code key=value;} format still readable on read for backwards compatibility). This
 * column is plaintext, with no encryption or access control beyond the database's own — avoid
 * putting anything header-worthy-but-sensitive (an auth token, a signed URL, ...) into
 * {@code OutboxEvent.headers} unless the table itself is treated as holding secrets.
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
 * on {@code OutboxSql.CREATE_TABLE_SQL} before changing this DDL.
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
public class JdbcOutboxRepository implements OutboxRepository, StaleLockRecoverable, StaleLockRelease, OutboxStatsProvider {

    // -------------------------------------------------------------------------
    // Fields
    // -------------------------------------------------------------------------

    private final String instanceId = UUID.randomUUID().toString();

    private final int leaseDurationSeconds;

    // Every timestamp column in this schema is either naive (PostgreSQL's auto-create/Flyway
    // TIMESTAMP(3) without a timezone) or auto-converting relative to a session timezone (MySQL's
    // DATETIME has neither issue, but earlier schema drift briefly gave next_retry_at MySQL's
    // TIMESTAMP type instead — see the V3 migrations). Binding every setTimestamp/getTimestamp
    // call through this UTC Calendar makes the JDBC driver always read/write those columns as
    // "wall-clock value == UTC representation of the Instant", regardless of the JVM's or
    // session's default timezone — otherwise two instances running with different TZ (or one
    // instance during a DST transition) could disagree on ordering/expiry comparisons by hours.
    // A fresh Calendar per call, not a shared field: Calendar is mutable and JDBC drivers are not
    // guaranteed to treat a caller-supplied one as read-only, so sharing one instance across the
    // concurrent callers of this @ApplicationScoped bean would be a data race.
    private static final TimeZone UTC = TimeZone.getTimeZone("UTC");

    private static Calendar utcCalendar() {
        return Calendar.getInstance(UTC);
    }

    private final AgroalDataSource dataSource;
    private final OutboxHeadersSerializer headersSerializer;

    // Chosen once at construction from outbox.ordering.dead-blocks-aggregate rather than branched
    // per query: the config value can't change at runtime, so there's no reason to re-decide it
    // on every claim. See OutboxSql.LOCK_PENDING_SQL_DEAD_BLOCKS/DEAD_ALLOWS for what these pick between.
    private final String lockPendingSql;
    private final String lockPendingHeadsSql;
    private final String lockFailedSql;
    private final String pgLockPendingHeadsSql;
    private final String pgLockFailedSql;

    // Whether the datasource is PostgreSQL, which gets its own claim queries (see the
    // "PostgreSQL claim queries" section of OutboxSql for why). Resolved lazily from the first
    // connection's metadata rather than in the constructor, so creating this bean never needs a
    // live database.
    private volatile Boolean postgres;

    @Inject
    public JdbcOutboxRepository(AgroalDataSource dataSource,
                                OutboxHeadersSerializer headersSerializer,
                                OutboxConfig config) {
        this.dataSource = dataSource;
        this.headersSerializer = headersSerializer;
        this.leaseDurationSeconds = config.jdbc().leaseDurationSeconds();

        boolean deadBlocksAggregate = config.ordering().deadBlocksAggregate();
        this.lockPendingSql = deadBlocksAggregate
                ? OutboxSql.LOCK_PENDING_SQL_DEAD_BLOCKS : OutboxSql.LOCK_PENDING_SQL_DEAD_ALLOWS;
        this.lockPendingHeadsSql = deadBlocksAggregate
                ? OutboxSql.LOCK_PENDING_HEADS_SQL_DEAD_BLOCKS : OutboxSql.LOCK_PENDING_HEADS_SQL_DEAD_ALLOWS;
        this.pgLockPendingHeadsSql = deadBlocksAggregate
                ? OutboxSql.PG_LOCK_PENDING_HEADS_SQL_DEAD_BLOCKS : OutboxSql.PG_LOCK_PENDING_HEADS_SQL_DEAD_ALLOWS;
        this.pgLockFailedSql = deadBlocksAggregate
                ? OutboxSql.PG_LOCK_FAILED_SQL_DEAD_BLOCKS : OutboxSql.PG_LOCK_FAILED_SQL_DEAD_ALLOWS;
        this.lockFailedSql = deadBlocksAggregate
                ? OutboxSql.LOCK_FAILED_SQL_DEAD_BLOCKS : OutboxSql.LOCK_FAILED_SQL_DEAD_ALLOWS;
    }

    // -------------------------------------------------------------------------
    // Internal — SQL execution helper
    // -------------------------------------------------------------------------

    @FunctionalInterface
    private interface SqlBinder {
        void bind(PreparedStatement ps) throws SQLException;
    }

    // Shared by every plain "prepare, bind, executeUpdate" call site (save/update/delete/lock
    // maintenance) so each of them only has to state its SQL, its own bind logic, and the error
    // message to wrap a SQLException in — not the connection/statement boilerplate. Statements
    // whose shape differs from that (claimEvents()'s lock+claim pair, loadByIds()'s query,
    // createTableIfNotExists()'s DDL via a plain Statement) intentionally stay outside this
    // helper rather than being forced into it.
    private int executeUpdate(String sql, String errorMessage, SqlBinder binder) {
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(sql)) {

            binder.bind(ps);
            return ps.executeUpdate();

        } catch (SQLException e) {
            throw new OutboxPersistenceException(errorMessage, e);
        }
    }

    // -------------------------------------------------------------------------
    // OutboxRepository implementation
    // -------------------------------------------------------------------------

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
            ps.setTimestamp(10, Timestamp.from(event.getCreatedAt()), utcCalendar());
            ps.setTimestamp(11, null, utcCalendar());
            ps.setTimestamp(12, null, utcCalendar());
            ps.setString(13, null);
        });
    }

    @Override
    public List<OutboxEvent> findPendingEvents(int batchSize) {
        return claimEvents(
                batchSize,
                conn -> {
                    PreparedStatement ps = conn.prepareStatement(isPostgres(conn) ? pgLockPendingHeadsSql : lockPendingSql);
                    ps.setInt(1, batchSize);
                    return ps;
                },
                (conn, ids, lease) -> {
                    PreparedStatement ps = conn.prepareStatement(claimSql(OutboxSql.CLAIM_PENDING_SQL_PREFIX, ids.size()));
                    ps.setTimestamp(1, lease, utcCalendar());
                    ps.setString(2, instanceId);
                    bindIds(ps, 3, ids);
                    return ps;
                }
        );
    }

    /**
     * Claims up to {@code batchSize} PENDING events, taking up to {@code maxEventsPerAggregate}
     * consecutive events ("a chain") per aggregate instead of only the earliest one. Runs inside
     * the caller's JTA transaction, like {@link #claimEvents} (see its Javadoc).
     * <p>
     * Two steps, one transaction:
     * <ol>
     *   <li>Chain heads: the regular one-per-aggregate claim query
     *       ({@code OutboxSql.LOCK_PENDING_HEADS_SQL_*}) — same predicates, same locking — so heads
     *       are chosen exactly as in a one-event claim. Heads alone take up to {@code batchSize}
     *       slots first, so a few hot aggregates can't crowd out cold ones.</li>
     *   <li>Chain tails: for each head that has more PENDING events, while batch capacity
     *       remains, the following events of its aggregate, locked with {@code SKIP LOCKED} and
     *       cut to the longest prefix that also matches a plain read of the same range — a
     *       skipped row would otherwise leave a gap in the chain (see
     *       {@code OutboxSql.LOCK_PENDING_TAIL_SQL}).</li>
     * </ol>
     * All heads and tails are then leased in one {@code UPDATE}, so a chain shares one lease and
     * {@link #recoverStaleLocks()} resets it as a whole.
     */
    @Override
    public List<OutboxEvent> findPendingEvents(int batchSize, int maxEventsPerAggregate) {
        if (maxEventsPerAggregate <= 1) return findPendingEvents(batchSize);
        if (batchSize <= 0) return List.of();

        List<String> claimedIds = new ArrayList<>();
        Timestamp leaseExpiry = Timestamp.from(Instant.now().plusSeconds(leaseDurationSeconds));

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
                    claimSql(OutboxSql.CLAIM_PENDING_SQL_PREFIX, claimedIds.size()))) {
                claimPs.setTimestamp(1, leaseExpiry, utcCalendar());
                claimPs.setString(2, instanceId);
                bindIds(claimPs, 3, claimedIds);
                claimPs.executeUpdate();
            }

            log.debug("Claimed {} event(s) in {} chain(s) for processing (instanceId={}).",
                    claimedIds.size(), heads.size(), instanceId);

        } catch (SQLException e) {
            // Same as claimEvents(): unchecked, so the ambient transaction rolls back and
            // releases every row lock taken above.
            throw new OutboxPersistenceException("Failed to claim outbox event chains", e);
        }

        return loadByIds(claimedIds);
    }

    private record ChainHead(String id, String aggregateId, long seq, boolean hasTail) {
    }

    // PostgreSQL: every tail in one statement (OutboxSql.PG_LOCK_PENDING_TAILS_SQL). Rows come back
    // numbered within their aggregate (the head is 1); a row skipped by SKIP LOCKED leaves a hole
    // in the numbering, so each tail is cut at the first number that isn't the next expected one.
    // Capacity is then handed out in head order, like the portable path, so the first heads' chains
    // are filled first. Rows locked here but not kept stay PENDING; their locks end with the claim.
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

    // Longest common prefix of the locked and the plainly-visible tail: the locked list can only
    // be missing rows (skipped because someone else holds a lock on them), never contain extra
    // ones, so the first mismatch marks the first gap and everything from there on is dropped.
    // Rows dropped this way stay PENDING; their FOR UPDATE locks end with the claim transaction.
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
            log.debug("Chain tail of aggregate {} cut from {} to {} event(s): a row in between is " +
                    "locked by another transaction.", head.aggregateId(), locked.size(), prefix);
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
                (conn, ids, lease) -> {
                    PreparedStatement ps = conn.prepareStatement(claimSql(OutboxSql.CLAIM_FAILED_SQL_PREFIX, ids.size()));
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
     * Same statement and lease-ownership guard as {@link #update(OutboxEvent)}, sent as one JDBC
     * batch over a single connection — {@code OutboxProcessor} uses this to persist all of a
     * cycle's PUBLISHED outcomes in one round-trip and one commit. A row whose lease was reclaimed
     * by another instance in the meantime is skipped (with the same warning as {@code update()}),
     * without affecting the other rows in the batch.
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
                    "Failed to batch-update " + events.size() + " outbox event(s)", e);
        }
    }

    private void bindUpdate(PreparedStatement ps, OutboxEvent event) throws SQLException {
        ps.setString(1, event.getStatus().name());
        ps.setInt(2, event.getRetryCount());
        ps.setString(3, event.getLastError());
        ps.setTimestamp(4, event.getPublishedAt() != null
                ? Timestamp.from(event.getPublishedAt()) : null, utcCalendar());
        ps.setTimestamp(5, event.getNextRetryAt() != null
                ? Timestamp.from(event.getNextRetryAt()) : null, utcCalendar());
        ps.setString(6, event.getId());
        ps.setString(7, instanceId);
    }

    private void warnUpdateSkipped(OutboxEvent event) {
        log.warn("Outbox event update skipped: lease no longer owned by this instance " +
                        "(id={}, attemptedStatus={}, instanceId={}). The event was likely " +
                        "reclaimed by another instance after a stale-lock recovery.",
                event.getId(), event.getStatus(), instanceId);
    }

    /**
     * Resets a {@code DEAD} event back to {@code PENDING} for a fresh publish attempt: clears
     * {@code retryCount}, {@code lastError}, {@code nextRetryAt}, and any lingering lease fields.
     * A no-op (returns {@code false}) for any id that isn't currently {@code DEAD} — including
     * one that was already requeued and moved on since the caller last checked.
     * <p>
     * Not part of {@link OutboxRepository} — this is an operator-recovery affordance specific to
     * this JDBC implementation, meant to replace hand-written SQL (see the README's "Manually
     * retrying a DEAD event" section). With {@code outbox.ordering.dead-blocks-aggregate=true}
     * (the default), the DEAD row was already blocking every later PENDING event of the same
     * aggregate, so requeuing it here can never reorder it behind them the way a raw
     * {@code UPDATE ... SET status='PENDING'} that skips clearing {@code retry_count}/
     * {@code next_retry_at} does not guarantee.
     *
     * @param id the {@code OutboxEvent} id to requeue
     * @return {@code true} if a DEAD row was found and reset, {@code false} otherwise
     */
    public boolean requeueDeadEvent(String id) {
        int updated = executeUpdate(OutboxSql.REQUEUE_DEAD_SQL, "Failed to requeue dead outbox event: " + id,
                ps -> ps.setString(1, id));
        return updated > 0;
    }

    /**
     * Returns a page of {@code DEAD} events, ordered by {@code createdAt} ascending (oldest
     * first — the order an operator would typically want to triage them in). Not part of
     * {@link OutboxRepository}, same as {@link #requeueDeadEvent}: an operator-facing browse
     * affordance for building an admin endpoint or Dev UI around, meant to replace ad hoc
     * {@code SELECT * FROM outbox_events WHERE status = 'DEAD'} queries.
     *
     * @param offset number of DEAD events to skip (0-based)
     * @param limit  maximum number of events to return
     * @return the requested page of DEAD events; empty if {@code offset} is past the end
     * @throws OutboxPersistenceException if the query could not be performed
     */
    public List<OutboxEvent> findDeadEvents(int offset, int limit) {
        List<OutboxEvent> events = new ArrayList<>();
        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(OutboxSql.SELECT_DEAD_PAGE_SQL)) {

            ps.setInt(1, limit);
            ps.setInt(2, offset);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    events.add(mapRow(rs));
                }
            }
        } catch (SQLException e) {
            throw new OutboxPersistenceException("Failed to load dead outbox events", e);
        }
        return events;
    }

    /**
     * Returns the current number of events in the given status — a cheap, single-purpose
     * alternative to {@link #currentBacklogStats()} when only one status is needed (e.g. a
     * lightweight health/readiness check, or paginating {@link #findDeadEvents} without loading
     * every page first). Not part of {@link OutboxRepository}, same as {@link #requeueDeadEvent}.
     *
     * @param status the status to count
     * @return number of events currently in {@code status}
     * @throws OutboxPersistenceException if the query could not be performed
     */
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
    public int deletePublishedOlderThan(int olderThanDays, int batchSize) {
        return deleteOlderThan(OutboxSql.DELETE_PUBLISHED_BATCH_SQL, olderThanDays, batchSize,
                "Failed to delete published outbox events");
    }

    @Override
    public int deleteDeadOlderThan(int olderThanDays, int batchSize) {
        return deleteOlderThan(OutboxSql.DELETE_DEAD_BATCH_SQL, olderThanDays, batchSize,
                "Failed to delete dead outbox events");
    }

    private int deleteOlderThan(String sql, int olderThanDays, int batchSize, String errorMessage) {
        Instant cutoff = Instant.now().minusSeconds((long) olderThanDays * 86400);
        return executeUpdate(sql, errorMessage, ps -> {
            ps.setTimestamp(1, Timestamp.from(cutoff), utcCalendar());
            ps.setInt(2, batchSize);
        });
    }

    @Override
    public long recoverStaleLocks() {
        int recovered = executeUpdate(OutboxSql.RECOVER_STALE_LOCKS_SQL, "Failed to recover stale outbox locks",
                ps -> ps.setTimestamp(1, Timestamp.from(Instant.now()), utcCalendar()));

        if (recovered > 0) {
            log.warn("Recovered {} stale-locked outbox event(s) back to PENDING (instanceId={}).",
                    recovered, instanceId);
        }
        return recovered;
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
     * never load the {@code -deployment} module and so don't go through the recorder. Index
     * creation is made idempotent by checking {@link DatabaseMetaData} first (see
     * {@link #createIndexIfMissing}) rather than {@code CREATE INDEX IF NOT EXISTS}, which MySQL
     * 8.x doesn't support — a failure on the index-creation statement itself (e.g. two instances
     * racing to create it on first startup) is logged at WARN and otherwise swallowed, since the
     * indexes are a performance optimization, not required for correctness, so a losing statement
     * in a genuine race should never fail startup.
     *
     * @throws OutboxPersistenceException if the table itself could not be created
     */
    public void createTableIfNotExists() {
        try (Connection conn = dataSource.getConnection();
             Statement stmt = conn.createStatement()) {

            boolean mysql = isMySql(conn);
            stmt.execute(OutboxSql.createTableSql(mysql));
            addSeqColumnIfMissing(conn, mysql);
            createIndexIfMissing(conn, "idx_outbox_status_created", OutboxSql.CREATE_INDEX_SQL);
            createIndexIfMissing(conn, "idx_outbox_aggregate_status", OutboxSql.CREATE_AGGREGATE_INDEX_SQL);
            createIndexIfMissing(conn, "idx_outbox_published_at", OutboxSql.CREATE_PUBLISHED_AT_INDEX_SQL);
            createIndexIfMissing(conn, "idx_outbox_status_next_retry_at", OutboxSql.CREATE_NEXT_RETRY_AT_INDEX_SQL);
            createIndexIfMissing(conn, "idx_outbox_aggregate_seq", OutboxSql.CREATE_AGGREGATE_SEQ_INDEX_SQL);
            log.info("Outbox JDBC table initialized (instanceId={}).", instanceId);

        } catch (SQLException e) {
            throw new OutboxPersistenceException("Failed to create outbox table", e);
        }
    }

    // DatabaseMetaData.getIndexInfo(), not "CREATE INDEX IF NOT EXISTS": that syntax is a
    // PostgreSQL/MariaDB extension MySQL 8.x rejects (see OutboxSql.CREATE_INDEX_SQL), so
    // CREATE_INDEX_SQL/CREATE_AGGREGATE_INDEX_SQL are plain, portable "CREATE INDEX" statements
    // and existence is checked here instead, uniformly across every supported dialect.
    private boolean isPostgres(Connection conn) throws SQLException {
        Boolean known = postgres;
        if (known == null) {
            known = conn.getMetaData().getDatabaseProductName().toLowerCase(Locale.ROOT).contains("postgresql");
            postgres = known;
        }
        return known;
    }

    private static boolean isMySql(Connection conn) throws SQLException {
        String product = conn.getMetaData().getDatabaseProductName().toLowerCase(Locale.ROOT);
        return product.contains("mysql") || product.contains("mariadb");
    }

    // A table auto-created by a version without seq survives CREATE TABLE IF NOT EXISTS
    // unchanged, and every claim query now needs seq — so upgrade it in place, with the same
    // steps as the Flyway V7 migration (see OutboxSql.ADD_SEQ_COLUMN_*).
    private void addSeqColumnIfMissing(Connection conn, boolean mysql) throws SQLException {
        try (ResultSet rs = conn.getMetaData().getColumns(conn.getCatalog(), null, "outbox_events", null)) {
            while (rs.next()) {
                if ("seq".equalsIgnoreCase(rs.getString("COLUMN_NAME"))) {
                    return;
                }
            }
        }
        log.warn("outbox_events has no seq column (created by an older version); adding it and " +
                "numbering existing rows by (created_at, id).");
        try (Statement stmt = conn.createStatement()) {
            for (String sql : mysql ? OutboxSql.ADD_SEQ_COLUMN_MYSQL : OutboxSql.ADD_SEQ_COLUMN_POSTGRESQL) {
                stmt.execute(sql);
            }
        }
    }

    private void createIndexIfMissing(Connection conn, String indexName, String createIndexSql) throws SQLException {
        try (ResultSet rs = conn.getMetaData().getIndexInfo(conn.getCatalog(), null, "outbox_events", false, false)) {
            while (rs.next()) {
                if (indexName.equalsIgnoreCase(rs.getString("INDEX_NAME"))) {
                    return;
                }
            }
        }
        try (Statement stmt = conn.createStatement()) {
            stmt.execute(createIndexSql);
        } catch (SQLException ex) {
            log.warn("Failed to create index {} on outbox_events (may already exist from a " +
                    "concurrent startup, or the schema is Flyway/Liquibase-managed): {}",
                    indexName, ex.getMessage());
        }
    }

    @Override
    public long releaseStaleLocks() {
        int released = executeUpdate(OutboxSql.RELEASE_STALE_LOCKS_SQL, "Failed to release stale outbox locks",
                ps -> ps.setString(1, instanceId));

        if (released > 0) {
            log.warn("Released {} locked outbox event(s) back to PENDING (instanceId={}).",
                    released, instanceId);
        }
        return released;
    }

    @Override
    public OutboxBacklogStats currentBacklogStats() {
        long pending = 0;
        long failed = 0;
        long dead = 0;
        Instant oldestPendingCreatedAt = null;

        try (Connection conn = dataSource.getConnection();
             PreparedStatement ps = conn.prepareStatement(OutboxSql.BACKLOG_STATS_SQL);
             ResultSet rs = ps.executeQuery()) {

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
        return new OutboxBacklogStats(pending, failed, dead, oldestPendingAgeSeconds);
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
     * {@code rollback}. It is always invoked (via {@code findPendingEvents}/{@code findFailedEvents})
     * from {@code OutboxProcessingTransactions.claimBatch()}, which is annotated
     * {@code @Transactional}. The connection returned by the Agroal datasource is therefore
     * already enlisted in the ambient JTA transaction managed by Narayana — calling
     * {@code setAutoCommit(false)} on an enlisted connection throws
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
    // ORDER BY seq ASC to preserve the ordering guarantee claimEvents() promises its
    // callers even though the ids were already claimed in that order.
    private List<OutboxEvent> loadByIds(List<String> ids) {
        if (ids.isEmpty()) return List.of();

        String sql = OutboxSql.SELECT_BY_IDS_PREFIX + inPlaceholders(ids.size()) + ")" + OutboxSql.ORDER_BY_SEQ_SUFFIX;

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

    // Completes an OutboxSql.CLAIM_*_SQL_PREFIX (which ends in an open "id IN (") into a full
    // statement for exactly ids.size() placeholders, mirroring loadByIds()'s use of
    // OutboxSql.SELECT_BY_IDS_PREFIX.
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
}
