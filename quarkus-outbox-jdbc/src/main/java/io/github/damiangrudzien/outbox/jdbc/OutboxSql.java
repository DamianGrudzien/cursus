package io.github.damiangrudzien.outbox.jdbc;

/**
 * SQL and DDL used by {@link JdbcOutboxRepository}, kept in one place so the repository class
 * itself only holds JDBC execution/transaction logic. Package-private — these strings are an
 * implementation detail of the JDBC storage module, never part of the public SPI.
 */
final class OutboxSql {

    private OutboxSql() {
    }

    // -------------------------------------------------------------------------
    // SQL
    // -------------------------------------------------------------------------

    static final String INSERT_SQL = """
            INSERT INTO outbox_events
                (id, event_type, aggregate_type, aggregate_id, payload, headers,
                 status, retry_count, last_error, created_at, published_at,
                 locked_until, locked_by)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    // The two NOT EXISTS predicates below guarantee that at most one event per aggregate_id is
    // ever claimable cluster-wide at a time: the first blocks an aggregate that already has an
    // event PROCESSING (possibly on another instance) or FAILED (still waiting for its retry —
    // otherwise a newer PENDING event of the same aggregate could jump ahead of it, reordering
    // delivery); the second admits only the aggregate's earliest PENDING row, so one claim never
    // takes two rows of the same aggregate (chains add those deliberately, see
    // LOCK_PENDING_TAIL_SQL).
    //
    // "Earliest" is by seq, a database-assigned, auto-incremented column (Flyway V7 / Liquibase
    // 0007), not by created_at: created_at comes from the application's clock and can be skewed
    // between instances or set by the caller, which would reorder an aggregate's events. seq reflects insertion order, which within one aggregate equals commit order as long
    // as the application serializes writes per aggregate (e.g. by locking the aggregate row in the
    // same transaction) — the same assumption Debezium's outbox router makes. seq is unique, so
    // there are no ties to break. created_at is still what orders aggregates against each other
    // (the outer ORDER BY, served by idx_outbox_status_created): that only decides which
    // aggregates get batch slots first, never the order within one aggregate.
    //
    // "No earlier PENDING row" (NOT EXISTS ... e3.seq < o.seq) instead of "o.id = (SELECT the
    // earliest id ... LIMIT 1)": equivalent, but PostgreSQL estimates the equality-with-subquery
    // form as very selective and then scans and sorts every PENDING row before applying LIMIT
    // (128 ms at 20k PENDING in a 1M-row table), whereas the anti-join form lets it walk
    // idx_outbox_status_created in order and stop at LIMIT (6.5 ms, same data). Window functions
    // (ROW_NUMBER() OVER ...) are not an option: PostgreSQL rejects them combined with FOR UPDATE.
    //
    // The /*+ INDEX(alias idx_outbox_aggregate_seq) */ comments are MySQL 8 optimizer hints (plain
    // comments to every other database): with statistics taken while PENDING/FAILED rows were
    // rare, MySQL runs these per-aggregate checks through idx_outbox_status_created instead —
    // scanning every PENDING row per candidate. Measured on MySQL 8.4 with a sudden 30k-row
    // backlog: 22 s for the PENDING claim without hints, 20 ms with them (5 ms vs 341 ms for
    // FAILED); MySqlJdbcOutboxRepositoryIT keeps it that way. Unlike FORCE INDEX, a hint naming
    // a missing index is only a warning, so a schema without V7's index still works.
    //
    // Two variants, selected once at construction time by JdbcOutboxRepository based on
    // quarkus.outbox.ordering.dead-blocks-aggregate: the DEAD-blocking one adds 'DEAD' to the NOT EXISTS
    // status list so a permanently-failed event keeps blocking its aggregate (preserving ordering
    // through a DEAD transition) until an operator resolves it; the non-blocking one is the
    // pre-1.0 behavior, trading that guarantee for throughput. See OutboxConfig.Ordering's
    // Javadoc for the full trade-off.
    static final String LOCK_PENDING_SQL_DEAD_BLOCKS = """
            SELECT id FROM outbox_events o
            WHERE status = 'PENDING'
              AND NOT EXISTS (
                  SELECT /*+ INDEX(e2 idx_outbox_aggregate_seq) */ 1 FROM outbox_events e2
                  WHERE e2.aggregate_id = o.aggregate_id
                    AND e2.status IN ('PROCESSING', 'FAILED', 'DEAD')
              )
              AND NOT EXISTS (
                  SELECT /*+ INDEX(e3 idx_outbox_aggregate_seq) */ 1 FROM outbox_events e3
                  WHERE e3.aggregate_id = o.aggregate_id
                    AND e3.status = 'PENDING'
                    AND e3.seq < o.seq
              )
            ORDER BY created_at ASC
            LIMIT ?
            FOR UPDATE SKIP LOCKED
            """;

    static final String LOCK_PENDING_SQL_DEAD_ALLOWS = """
            SELECT id FROM outbox_events o
            WHERE status = 'PENDING'
              AND NOT EXISTS (
                  SELECT /*+ INDEX(e2 idx_outbox_aggregate_seq) */ 1 FROM outbox_events e2
                  WHERE e2.aggregate_id = o.aggregate_id
                    AND e2.status IN ('PROCESSING', 'FAILED')
              )
              AND NOT EXISTS (
                  SELECT /*+ INDEX(e3 idx_outbox_aggregate_seq) */ 1 FROM outbox_events e3
                  WHERE e3.aggregate_id = o.aggregate_id
                    AND e3.status = 'PENDING'
                    AND e3.seq < o.seq
              )
            ORDER BY created_at ASC
            LIMIT ?
            FOR UPDATE SKIP LOCKED
            """;

    static final String LOCK_FAILED_SQL_DEAD_BLOCKS = """
            SELECT id FROM outbox_events o
            WHERE status = 'FAILED'
              AND retry_count < ?
              AND next_retry_at <= ?
              AND NOT EXISTS (
                  SELECT /*+ INDEX(e2 idx_outbox_aggregate_seq) */ 1 FROM outbox_events e2
                  WHERE e2.aggregate_id = o.aggregate_id
                    AND e2.status IN ('PROCESSING', 'DEAD')
              )
              AND o.id = (
                  SELECT /*+ INDEX(e3 idx_outbox_aggregate_seq) */ e3.id FROM outbox_events e3
                  WHERE e3.aggregate_id = o.aggregate_id
                    AND e3.status = 'FAILED'
                    AND e3.retry_count < ?
                    AND e3.next_retry_at <= ?
                  ORDER BY e3.seq ASC
                  LIMIT 1
              )
            ORDER BY created_at ASC
            LIMIT ?
            FOR UPDATE SKIP LOCKED
            """;

    static final String LOCK_FAILED_SQL_DEAD_ALLOWS = """
            SELECT id FROM outbox_events o
            WHERE status = 'FAILED'
              AND retry_count < ?
              AND next_retry_at <= ?
              AND NOT EXISTS (
                  SELECT /*+ INDEX(e2 idx_outbox_aggregate_seq) */ 1 FROM outbox_events e2
                  WHERE e2.aggregate_id = o.aggregate_id
                    AND e2.status = 'PROCESSING'
              )
              AND o.id = (
                  SELECT /*+ INDEX(e3 idx_outbox_aggregate_seq) */ e3.id FROM outbox_events e3
                  WHERE e3.aggregate_id = o.aggregate_id
                    AND e3.status = 'FAILED'
                    AND e3.retry_count < ?
                    AND e3.next_retry_at <= ?
                  ORDER BY e3.seq ASC
                  LIMIT 1
              )
            ORDER BY created_at ASC
            LIMIT ?
            FOR UPDATE SKIP LOCKED
            """;

    // Chain claiming (quarkus.outbox.ordering.max-events-per-aggregate > 1), step 1: exactly the
    // LOCK_PENDING_SQL_* queries above — so the head of every chain is chosen, and locked, by the
    // same proven predicates as a one-event claim — plus the columns step 2 needs and a has_tail
    // flag, so step 2 only runs for aggregates that actually have more PENDING events. The locked
    // head doubles as the aggregate's mutex for the rest of the claim transaction: another
    // instance's claim can't pick any later event of this aggregate as its own head, because the
    // earliest-per-aggregate predicate still resolves to our (locked, skipped) head, and after
    // commit every claimed row is PROCESSING, which the NOT EXISTS predicate blocks on.
    static final String LOCK_PENDING_HEADS_SQL_DEAD_BLOCKS = withChainColumns(LOCK_PENDING_SQL_DEAD_BLOCKS);
    static final String LOCK_PENDING_HEADS_SQL_DEAD_ALLOWS = withChainColumns(LOCK_PENDING_SQL_DEAD_ALLOWS);

    private static String withChainColumns(String lockPendingSql) {
        String select = "SELECT id FROM outbox_events o";
        if (!lockPendingSql.startsWith(select)) {
            throw new IllegalStateException("Unexpected claim query shape: " + lockPendingSql);
        }
        return """
                SELECT o.id, o.aggregate_id, o.seq,
                       EXISTS (
                           SELECT /*+ INDEX(t idx_outbox_aggregate_seq) */ 1 FROM outbox_events t
                           WHERE t.aggregate_id = o.aggregate_id
                             AND t.status = 'PENDING'
                             AND t.id <> o.id
                       ) AS has_tail
                FROM outbox_events o""" + lockPendingSql.substring(select.length());
    }

    // Chain claiming, step 2 (per head with has_tail): the next PENDING events of the head's
    // aggregate after the head, in the same seq order the head was picked by, up to
    // the chain's remaining length. SKIP LOCKED can leave a gap (e.g. MySQL next-key locks held
    // by another instance's scan), and a gap would let a later event be published before the
    // skipped one — so JdbcOutboxRepository runs this twice, locking and then plain
    // (SELECT_PENDING_TAIL_SQL), and keeps only the longest common prefix of the two id lists.
    // No NOWAIT: an error inside the claim transaction would abort it (PostgreSQL) and lose the
    // whole batch, not just this chain.
    static final String LOCK_PENDING_TAIL_SQL = """
            SELECT /*+ INDEX(outbox_events idx_outbox_aggregate_seq) */ id FROM outbox_events
            WHERE aggregate_id = ?
              AND status = 'PENDING'
              AND seq > ?
            ORDER BY seq ASC
            LIMIT ?
            FOR UPDATE SKIP LOCKED
            """;

    static final String SELECT_PENDING_TAIL_SQL = """
            SELECT /*+ INDEX(outbox_events idx_outbox_aggregate_seq) */ id FROM outbox_events
            WHERE aggregate_id = ?
              AND status = 'PENDING'
              AND seq > ?
            ORDER BY seq ASC
            LIMIT ?
            """;

    // -------------------------------------------------------------------------
    // PostgreSQL claim queries: no correlated subqueries
    // -------------------------------------------------------------------------
    //
    // Why a separate set for PostgreSQL: every portable claim query above is a set of correlated
    // per-row checks (NOT EXISTS / earliest-per-aggregate), and how fast those run depends
    // entirely on the planner picking a per-aggregate index probe for them. It only does that
    // when its statistics roughly match reality. An outbox table's statistics are routinely far
    // off exactly when it matters: normally almost every row is PUBLISHED, so the planner believes
    // PENDING/FAILED rows are rare; when a broker outage or load spike suddenly creates tens of
    // thousands of them, and before autovacuum re-analyzes the table, it plans those checks as
    // scans of the whole (status, created_at) range per candidate row — quadratic. Measured on
    // 24k PENDING + 5.6k FAILED with stale statistics: 7.5 s (anti-join form) to 54 s (the
    // original "o.id = (SELECT ... LIMIT 1)" form) per claim, versus ~50 ms with fresh statistics.
    // In the stress app that stalled every instance for 30+ s during flaky-broker.
    //
    // These queries instead compute everything per aggregate in single passes that no statistics
    // can turn quadratic: one MATERIALIZED CTE of blocked aggregates (hashed NOT IN), one of the
    // PENDING/FAILED rows numbered per aggregate by seq (one sort), and a join back to
    // outbox_events by primary key to lock the chosen rows. ~60 ms for the same data with stale
    // or fresh statistics alike, and at 1M rows with 10k rows blocked behind a DEAD event.
    //
    // The recheck on the locked row is written "o.status || '' = '...'" on purpose: a plain
    // "o.status = '...'" is indexable, and with the same stale statistics the planner joins via
    // the (status, created_at) index instead of the primary key — quadratic again. The recheck
    // itself is load-bearing: after SKIP LOCKED locks a row that another transaction changed and
    // committed after this statement's snapshot, PostgreSQL re-evaluates the locked table's quals
    // against the new row version, which is what stops a claim from taking a row another instance
    // has just claimed. The CTEs' rows come from the snapshot and are not rechecked, which is
    // fine: a head that became PROCESSING elsewhere fails the recheck, and an aggregate that got
    // blocked after the snapshot got blocked by claiming exactly that head.
    //
    // "%s" is the blocking status list (depends on quarkus.outbox.ordering.dead-blocks-aggregate).
    private static final String PG_LOCK_PENDING_HEADS_TEMPLATE = """
            WITH blocked AS MATERIALIZED (
                SELECT DISTINCT aggregate_id FROM outbox_events WHERE status IN (%s)
            ),
            pending AS MATERIALIZED (
                SELECT id, aggregate_id, created_at,
                       COUNT(*) OVER (PARTITION BY aggregate_id) AS pending_count,
                       ROW_NUMBER() OVER (PARTITION BY aggregate_id ORDER BY seq) AS rn
                FROM outbox_events
                WHERE status = 'PENDING'
            )
            SELECT o.id, o.aggregate_id, o.seq, p.pending_count > 1 AS has_tail
            FROM pending p
            JOIN outbox_events o ON o.id = p.id
            WHERE p.rn = 1
              AND p.aggregate_id NOT IN (SELECT aggregate_id FROM blocked)
              AND o.status || '' = 'PENDING'
            ORDER BY p.created_at ASC
            LIMIT ?
            FOR UPDATE OF o SKIP LOCKED
            """;

    static final String PG_LOCK_PENDING_HEADS_SQL_DEAD_BLOCKS =
            PG_LOCK_PENDING_HEADS_TEMPLATE.formatted("'PROCESSING', 'FAILED', 'DEAD'");
    static final String PG_LOCK_PENDING_HEADS_SQL_DEAD_ALLOWS =
            PG_LOCK_PENDING_HEADS_TEMPLATE.formatted("'PROCESSING', 'FAILED'");

    // All chain tails of one claim in one statement: rows numbered 2..K within their aggregate's
    // PENDING rows (the locked head is number 1). A row skipped by SKIP LOCKED shows up as a
    // missing number, so JdbcOutboxRepository keeps, per aggregate, only the run 2, 3, ... up to
    // the first gap — the same no-gap rule as the portable path's double read. Bound to the heads'
    // aggregate ids (a text[] parameter), so it's a single pass over those aggregates' PENDING
    // rows whatever the statistics say.
    static final String PG_LOCK_PENDING_TAILS_SQL = """
            WITH pending AS MATERIALIZED (
                SELECT id, aggregate_id,
                       ROW_NUMBER() OVER (PARTITION BY aggregate_id ORDER BY seq) AS rn
                FROM outbox_events
                WHERE status = 'PENDING'
                  AND aggregate_id = ANY (?)
            )
            SELECT o.id, p.aggregate_id, p.rn
            FROM pending p
            JOIN outbox_events o ON o.id = p.id
            WHERE p.rn BETWEEN 2 AND ?
              AND o.status || '' = 'PENDING'
            ORDER BY p.aggregate_id, p.rn
            FOR UPDATE OF o SKIP LOCKED
            """;

    private static final String PG_LOCK_FAILED_TEMPLATE = """
            WITH blocked AS MATERIALIZED (
                SELECT DISTINCT aggregate_id FROM outbox_events WHERE status IN (%s)
            ),
            failed AS MATERIALIZED (
                SELECT id, aggregate_id, created_at,
                       ROW_NUMBER() OVER (PARTITION BY aggregate_id ORDER BY seq) AS rn
                FROM outbox_events
                WHERE status = 'FAILED'
                  AND retry_count < ?
                  AND next_retry_at <= ?
            )
            SELECT o.id
            FROM failed f
            JOIN outbox_events o ON o.id = f.id
            WHERE f.rn = 1
              AND f.aggregate_id NOT IN (SELECT aggregate_id FROM blocked)
              AND o.status || '' = 'FAILED'
            ORDER BY f.created_at ASC
            LIMIT ?
            FOR UPDATE OF o SKIP LOCKED
            """;

    static final String PG_LOCK_FAILED_SQL_DEAD_BLOCKS = PG_LOCK_FAILED_TEMPLATE.formatted("'PROCESSING', 'DEAD'");
    static final String PG_LOCK_FAILED_SQL_DEAD_ALLOWS = PG_LOCK_FAILED_TEMPLATE.formatted("'PROCESSING'");

    // Claiming binds the same lease/instanceId (and, for FAILED, maxRetryCount) to every row of
    // the batch, so all claimed ids are set to PROCESSING in a single UPDATE ... WHERE id IN (...)
    // rather than one round trip per row — completed dynamically by JdbcOutboxRepository since the
    // number of ids varies per cycle (see SELECT_BY_IDS_PREFIX for the same pattern). The
    // "AND status = '...'" guard is defense in depth, not load-bearing: these ids were already
    // locked by this same transaction's FOR UPDATE SKIP LOCKED, so no other transaction could
    // have changed their status in between.
    static final String CLAIM_PENDING_SQL_PREFIX = """
            UPDATE outbox_events
            SET status       = 'PROCESSING',
                locked_until = ?,
                locked_by    = ?
            WHERE status = 'PENDING'
              AND id IN (
            """;

    static final String CLAIM_FAILED_SQL_PREFIX = """
            UPDATE outbox_events
            SET status       = 'PROCESSING',
                locked_until = ?,
                locked_by    = ?
            WHERE status = 'FAILED'
              AND retry_count < ?
              AND id IN (
            """;

    static final String SELECT_BY_IDS_PREFIX = "SELECT * FROM outbox_events WHERE id IN (";

    // Backs JdbcOutboxRepository.findDeadEvents(offset, limit) — a browse/triage page, not a
    // claim: no FOR UPDATE, ordered oldest-first (the order an operator would typically want to
    // work through them in).
    // "id ASC" as a tiebreaker: without it, two DEAD rows sharing the same created_at (a real
    // possibility at whole-millisecond-or-coarser precision — see the comment on LOCK_PENDING_SQL
    // for the same issue) would sort in an unspecified order across repeated calls, making
    // pagination unstable (a row could be skipped or repeated across two calls with different
    // offsets).
    static final String SELECT_DEAD_PAGE_SQL = """
            SELECT * FROM outbox_events
            WHERE status = 'DEAD'
            ORDER BY created_at ASC, id ASC
            LIMIT ? OFFSET ?
            """;

    // Backs JdbcOutboxRepository.findFailedEventsPage(offset, limit) — a browse/triage page, not
    // a claim: no FOR UPDATE, unlike findFailedEvents(batchSize, maxRetryCount) which locks rows
    // for retry. Ordered by next_retry_at (soonest-due first, the order an operator would want to
    // see what's coming up next); "id ASC" tiebreaker for the same pagination-stability reason as
    // SELECT_DEAD_PAGE_SQL.
    static final String SELECT_FAILED_PAGE_SQL = """
            SELECT * FROM outbox_events
            WHERE status = 'FAILED'
            ORDER BY next_retry_at ASC, id ASC
            LIMIT ? OFFSET ?
            """;

    // Backs JdbcOutboxRepository.countByStatus(status).
    static final String COUNT_BY_STATUS_SQL = """
            SELECT COUNT(*) FROM outbox_events WHERE status = ?
            """;

    // Same per-aggregate order as the claim queries (seq): OutboxProcessor publishes a chain
    // (quarkus.outbox.ordering.max-events-per-aggregate > 1) in exactly the order loadByIds() returns it.
    static final String ORDER_BY_SEQ_SUFFIX = " ORDER BY seq ASC";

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
    static final String UPDATE_SQL = """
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

    // Only touches a currently-DEAD row (defense in depth: a stale caller retrying this on an
    // id that has since moved on, e.g. requeued and republished already, must not stomp it back
    // to PENDING). Clears retry_count/last_error/next_retry_at/lock fields so the requeued event
    // gets a genuinely fresh set of attempts, not a continuation of the ones that killed it.
    static final String REQUEUE_DEAD_SQL = """
            UPDATE outbox_events
            SET status        = 'PENDING',
                retry_count   = 0,
                last_error    = NULL,
                next_retry_at = NULL,
                locked_until  = NULL,
                locked_by     = NULL
            WHERE id = ?
              AND status = 'DEAD'
            """;

    // Deletes at most one batch (the innermost LIMIT ?), not every eligible row: an unbounded
    // single-statement DELETE over a large backlog can hold locks and generate replication/WAL
    // volume for far longer than a single batch would. JdbcOutboxRepository calls this repeatedly
    // until a call deletes fewer than the batch size. The double-nested "IN (SELECT id FROM
    // (SELECT id FROM ... LIMIT ?) AS batch)" form, not a direct "DELETE ... WHERE id IN (SELECT
    // id FROM outbox_events WHERE ...)": MySQL rejects selecting from the same table a DELETE
    // targets directly in a subquery ("You can't specify target table for update in FROM clause")
    // unless it's wrapped in a derived table first, which is also valid, portable SQL on
    // PostgreSQL.
    static final String DELETE_PUBLISHED_BATCH_SQL = """
            DELETE FROM outbox_events
            WHERE id IN (
                SELECT id FROM (
                    SELECT id FROM outbox_events
                    WHERE status = 'PUBLISHED'
                      AND published_at < ?
                    LIMIT ?
                ) AS batch
            )
            """;

    static final String DELETE_DEAD_BATCH_SQL = """
            DELETE FROM outbox_events
            WHERE id IN (
                SELECT id FROM (
                    SELECT id FROM outbox_events
                    WHERE status = 'DEAD'
                      AND created_at < ?
                    LIMIT ?
                ) AS batch
            )
            """;

    // Backs OutboxStatsProvider.currentBacklogStats() — one grouped scan instead of three
    // separate COUNT(*) queries. idx_outbox_status_created (status, created_at) covers this: the
    // leading column is status, and created_at is already there for MIN(created_at) — a real
    // covering index for this query, not just an assist.
    static final String BACKLOG_STATS_SQL = """
            SELECT status, COUNT(*) AS cnt, MIN(created_at) AS oldest_created_at
            FROM outbox_events
            WHERE status IN ('PENDING', 'FAILED', 'DEAD')
            GROUP BY status
            """;

    // Backs the blocked-aggregate numbers of OutboxBacklogStats: PENDING events whose aggregate
    // has a FAILED (or, with dead-blocks-aggregate, DEAD) event — the ones the claim queries skip.
    // Driven from the small set of blocking aggregates (a join, not a correlated EXISTS per
    // PENDING row), so it stays cheap on a large backlog. "%s" is the blocking status list.
    private static final String BLOCKED_BACKLOG_TEMPLATE = """
            SELECT COUNT(DISTINCT p.aggregate_id) AS blocked_aggregates, COUNT(*) AS blocked_pending
            FROM (SELECT DISTINCT aggregate_id FROM outbox_events WHERE status IN (%s)) b
            JOIN outbox_events p ON p.aggregate_id = b.aggregate_id
            WHERE p.status = 'PENDING'
            """;
    static final String BLOCKED_BACKLOG_SQL_DEAD_BLOCKS = BLOCKED_BACKLOG_TEMPLATE.formatted("'FAILED', 'DEAD'");
    static final String BLOCKED_BACKLOG_SQL_DEAD_ALLOWS = BLOCKED_BACKLOG_TEMPLATE.formatted("'FAILED'");

    static final String RECOVER_STALE_LOCKS_SQL = """
            UPDATE outbox_events
            SET status       = 'PENDING',
                locked_until = NULL,
                locked_by    = NULL
            WHERE status = 'PROCESSING'
              AND locked_until < ?
            """;

    static final String RELEASE_STALE_LOCKS_SQL = """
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
    // schema definition for consumers who disable quarkus.outbox.jdbc.auto-create-table, and must not
    // drift from what this auto-create path produces.
    //
    // Dialect-specific in two places, filled in by createTableSql() — the same column types the
    // Flyway/Liquibase scripts use, so a table doesn't differ depending on how it was created:
    // - {TS}: TIMESTAMPTZ on PostgreSQL (V1); DATETIME(3) on MySQL/MariaDB (V1) — never MySQL's
    //   TIMESTAMP, which converts through the session time zone and ends in 2038 (a long retry
    //   backoff can already compute next_retry_at past that); TIMESTAMP(3) elsewhere. Values are
    //   written and read through a UTC Calendar either way (JdbcOutboxRepository.utcCalendar()).
    // - {SEQ_COLUMN}: see SEQ_COLUMN_* below.
    static final String CREATE_TABLE_SQL = """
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
                created_at     {TS}            NOT NULL,
                published_at   {TS},
                locked_until   {TS},
                locked_by      VARCHAR(255),
                next_retry_at  {TS},
                seq            {SEQ_COLUMN}
            )
            """;

    // The only non-portable part of CREATE_TABLE_SQL: an auto-incremented, unique seq column.
    // MySQL/MariaDB only have AUTO_INCREMENT (which must be a key, hence UNIQUE); PostgreSQL 10+
    // (and other databases following the SQL standard) have identity columns.
    static final String SEQ_COLUMN_MYSQL = "BIGINT NOT NULL AUTO_INCREMENT UNIQUE";
    static final String SEQ_COLUMN_STANDARD = "BIGINT GENERATED BY DEFAULT AS IDENTITY UNIQUE";

    static String createTableSql(Dialect dialect) {
        return CREATE_TABLE_SQL
                .replace("{TS}", switch (dialect) {
                    case POSTGRESQL -> "TIMESTAMPTZ";
                    case MYSQL -> "DATETIME(3)";
                    case OTHER -> "TIMESTAMP(3)";
                })
                .replace("{SEQ_COLUMN}", dialect == Dialect.MYSQL ? SEQ_COLUMN_MYSQL : SEQ_COLUMN_STANDARD);
    }

    enum Dialect { POSTGRESQL, MYSQL, OTHER }

    static final String[] TIMESTAMP_COLUMNS = {"created_at", "published_at", "locked_until", "next_retry_at"};

    // Upgrade path for timestamp columns of tables auto-created before the DDL above became
    // dialect-specific (all were TIMESTAMP(3)). Values were written as UTC wall-clock time
    // (UTC Calendar), so PostgreSQL reinterprets them AT TIME ZONE 'UTC'. MySQL's TIMESTAMP
    // -> DATETIME conversion renders each value in the session time zone — the same zone the
    // original literal was interpreted in when written — so it round-trips the UTC wall-clock
    // literal unchanged. "%s" is the column name.
    static final String ALTER_TIMESTAMP_TO_TIMESTAMPTZ_POSTGRESQL =
            "ALTER TABLE outbox_events ALTER COLUMN %1$s TYPE TIMESTAMPTZ USING %1$s AT TIME ZONE 'UTC'";
    static final String ALTER_TIMESTAMP_TO_DATETIME_MYSQL = "ALTER TABLE outbox_events MODIFY %s DATETIME(3) %s";

    // Upgrade path for tables auto-created before seq existed (same steps as Flyway V7): add the
    // column, number existing rows in their old (created_at, id) order so in-flight PENDING
    // backlogs keep their order, then make it auto-incrementing from there on.
    static final String[] ADD_SEQ_COLUMN_POSTGRESQL = {
            "ALTER TABLE outbox_events ADD COLUMN seq BIGINT",
            """
            UPDATE outbox_events o SET seq = r.rn
            FROM (SELECT id, ROW_NUMBER() OVER (ORDER BY created_at, id) AS rn FROM outbox_events) r
            WHERE o.id = r.id
            """,
            "ALTER TABLE outbox_events ALTER COLUMN seq SET NOT NULL",
            "ALTER TABLE outbox_events ADD CONSTRAINT uk_outbox_events_seq UNIQUE (seq)",
            "ALTER TABLE outbox_events ALTER COLUMN seq ADD GENERATED BY DEFAULT AS IDENTITY",
            "SELECT setval(pg_get_serial_sequence('outbox_events', 'seq'), COALESCE((SELECT MAX(seq) FROM outbox_events), 0) + 1, false)"
    };

    static final String[] ADD_SEQ_COLUMN_MYSQL = {
            "ALTER TABLE outbox_events ADD COLUMN seq BIGINT NULL",
            """
            UPDATE outbox_events o
            JOIN (SELECT id, ROW_NUMBER() OVER (ORDER BY created_at, id) AS rn FROM outbox_events) r ON o.id = r.id
            SET o.seq = r.rn
            """,
            "ALTER TABLE outbox_events MODIFY seq BIGINT NOT NULL AUTO_INCREMENT, ADD UNIQUE KEY uk_outbox_events_seq (seq)"
    };

    // No "IF NOT EXISTS": MySQL 8.x doesn't support it on CREATE INDEX (MariaDB-only extension;
    // see the MySQL Flyway V4 migration for the same issue). JdbcOutboxRepository.createTableIfNotExists()
    // checks for the index's existence via DatabaseMetaData before running this, instead of
    // relying on dialect-specific SQL syntax to make it idempotent.
    static final String CREATE_INDEX_SQL = """
            CREATE INDEX idx_outbox_status_created
            ON outbox_events(status, created_at)
            """;

    // Supports DELETE_PUBLISHED_BATCH_SQL's WHERE status = 'PUBLISHED' AND published_at < ?.
    // (DELETE_DEAD_BATCH_SQL's WHERE status = 'DEAD' AND created_at < ? is already served by
    // idx_outbox_status_created above — no separate index needed for it.) Without this, the
    // cleanup job's own claimed WHERE clause falls back to a full table scan on every batch,
    // exactly the kind of cost batching is meant to avoid. Same "IF NOT EXISTS" caveat as
    // CREATE_INDEX_SQL above.
    static final String CREATE_PUBLISHED_AT_INDEX_SQL = """
            CREATE INDEX idx_outbox_published_at
            ON outbox_events(status, published_at)
            """;

    // Supports LOCK_FAILED_SQL_*'s WHERE status = 'FAILED' AND next_retry_at <= ? (and its
    // earliest-per-aggregate correlated subquery) — without this, that query is a sequential
    // scan whenever FAILED rows exist. A full (status, next_retry_at) index, not a partial one:
    // auto-create keeps its index DDL dialect-agnostic, and MySQL has no partial indexes at all; the Flyway/Liquibase migrations give PostgreSQL
    // consumers the more targeted partial version instead. Same "IF NOT EXISTS" caveat as
    // CREATE_INDEX_SQL above.
    static final String CREATE_NEXT_RETRY_AT_INDEX_SQL = """
            CREATE INDEX idx_outbox_status_next_retry_at
            ON outbox_events(status, next_retry_at)
            """;

    // Serves the per-aggregate predicates of every claim query straight off the index: the
    // NOT EXISTS (... status IN (...)) blocker and the earlier-PENDING check (e3.seq < o.seq) on
    // PENDING, the earliest-FAILED subquery (ORDER BY seq LIMIT 1), and the chain tail query
    // (seq > ? ORDER BY seq). Replaces idx_outbox_aggregate_order (created_at, id) from V6, which
    // stopped matching any query once ordering moved to seq. It also supersedes
    // idx_outbox_aggregate_status (aggregate_id, status) from V4, a strict prefix of it, which V8
    // drops and auto-create no longer creates. Same "IF NOT EXISTS" caveat as CREATE_INDEX_SQL
    // above.
    static final String CREATE_AGGREGATE_SEQ_INDEX_SQL = """
            CREATE INDEX idx_outbox_aggregate_seq
            ON outbox_events(aggregate_id, status, seq)
            """;
}
