package io.github.damiangrudzien.cursus.jdbc;

/**
 * SQL and DDL of {@link JdbcOutboxRepository}.
 */
final class OutboxSql {

    private OutboxSql() {
    }

    static final String INSERT_SQL = """
            INSERT INTO outbox_events
                (id, event_type, aggregate_type, aggregate_id, payload, headers,
                 status, retry_count, last_error, created_at, published_at,
                 locked_until, locked_by)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """;

    // Claiming a head. The first NOT EXISTS blocks an aggregate with an event in flight or failed,
    // so that nothing overtakes it; the second admits only the aggregate's earliest PENDING row.
    // Earliest by seq, assigned by the database: created_at comes from the application's clock, and
    // only decides which aggregates get a batch slot first. Within an aggregate seq is commit order
    // as long as the application serializes its writes, e.g. by locking the aggregate's row.
    //
    // The /*+ INDEX(...) */ comments are MySQL optimizer hints, plain comments elsewhere: with
    // statistics from when PENDING rows were rare, MySQL would scan them all per candidate. Unlike
    // FORCE INDEX, a hint naming a missing index is only a warning.
    //
    // The DEAD_BLOCKS variants also stop at a DEAD event, DEAD_ALLOWS don't
    // (quarkus.cursus.ordering.dead-blocks-aggregate).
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

    // Chain claiming, step 1: the queries above plus the columns step 2 needs. The locked head is
    // the aggregate's mutex: another claim still resolves to it as the earliest row, and skips it.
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

    // MySQL/MariaDB, after a PENDING claim locked its heads: those that turn out not to be their
    // aggregate's head. InnoDB's FOR UPDATE reads the latest committed rows, while the claim's
    // subqueries read the statement's snapshot. So a long claim can skip e1 while its transaction is
    // open, find e2 committed further on, and not see e1 in that snapshot. A new statement has a
    // fresh snapshot at READ COMMITTED, with e1 in it whenever e2 is. PostgreSQL's scan is limited
    // to its snapshot, so it never finds e2.
    private static final String RECHECK_HEADS_TEMPLATE = """
            SELECT o.id FROM outbox_events o
            WHERE (EXISTS (
                       SELECT /*+ INDEX(e2 idx_outbox_aggregate_seq) */ 1 FROM outbox_events e2
                       WHERE e2.aggregate_id = o.aggregate_id
                         AND e2.status IN (%s)
                   )
                   OR EXISTS (
                       SELECT /*+ INDEX(e3 idx_outbox_aggregate_seq) */ 1 FROM outbox_events e3
                       WHERE e3.aggregate_id = o.aggregate_id
                         AND e3.status = 'PENDING'
                         AND e3.seq < o.seq
                   ))
              AND o.id IN (
            """;
    static final String RECHECK_HEADS_SQL_PREFIX_DEAD_BLOCKS =
            RECHECK_HEADS_TEMPLATE.formatted("'PROCESSING', 'FAILED', 'DEAD'");
    static final String RECHECK_HEADS_SQL_PREFIX_DEAD_ALLOWS =
            RECHECK_HEADS_TEMPLATE.formatted("'PROCESSING', 'FAILED'");

    // Chain claiming, step 2: the PENDING events after a head. SKIP LOCKED can leave a gap, which
    // would let a later event overtake the skipped one, so this runs twice, locking and plain
    // (SELECT_PENDING_TAIL_SQL), and only their common prefix is kept. No NOWAIT: on PostgreSQL an
    // error would abort the whole claim transaction.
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

    // PostgreSQL claim queries
    //
    // The portable queries rely on the planner choosing a per-aggregate index probe, which takes
    // fresh statistics. They are stale exactly when it matters: after a sudden backlog, rows
    // believed rare get scanned per candidate, which is quadratic. These queries leave no choice:
    // - The outer query walks one status in created_at order and stops at LIMIT. Only
    //   idx_outbox_status_created serves both its filter and its order.
    // - Each per-aggregate check is a LIMIT 1 scalar subquery, never flattened into a join, whose
    //   row-value WHERE and ORDER BY only idx_outbox_aggregate_seq can serve: one index descent.
    // A claim therefore costs the rows it walks: about a batch, more when the oldest rows belong to
    // blocked or hot aggregates, but independent of the backlog behind them.
    //
    // The first probe returns the aggregate's first row in (status, seq) order, starting from the
    // lowest blocking status. That relies on DEAD < FAILED < PENDING < PROCESSING, which holds for
    // upper-case ASCII in every collation. A blocking row there means the aggregate is blocked;
    // otherwise it is the earliest row of the claimed status, which must be the walked row itself.
    // PROCESSING sorts after PENDING, so it needs a second probe.
    //
    // "o.status = '...'" also matters for concurrency: SKIP LOCKED re-evaluates it on a row changed
    // after the snapshot, which stops a claim from taking a row another instance has just claimed.
    //
    // %1$s is the lowest blocking status: DEAD, or FAILED with dead-blocks-aggregate off.
    private static final String PG_LOCK_PENDING_HEADS_TEMPLATE = """
            SELECT o.id, o.aggregate_id, o.seq,
                   COALESCE((SELECT t.aggregate_id = o.aggregate_id AND t.status = 'PENDING'
                             FROM outbox_events t
                             WHERE (t.aggregate_id, t.status, t.seq) > (o.aggregate_id, 'PENDING', o.seq)
                             ORDER BY t.aggregate_id, t.status, t.seq
                             LIMIT 1), FALSE) AS has_tail
            FROM outbox_events o
            WHERE o.status = 'PENDING'
              AND (SELECT f.status = 'PENDING' AND f.seq = o.seq
                   FROM outbox_events f
                   WHERE (f.aggregate_id, f.status) >= (o.aggregate_id, '%1$s')
                   ORDER BY f.aggregate_id, f.status, f.seq
                   LIMIT 1)
              AND NOT %2$s
            ORDER BY o.created_at ASC
            LIMIT ?
            FOR UPDATE OF o SKIP LOCKED
            """;

    // Does the walked row's aggregate have a PROCESSING row?
    private static final String PG_PROCESSING_PROBE = """
            COALESCE((SELECT p.aggregate_id = o.aggregate_id AND p.status = 'PROCESSING'
                      FROM outbox_events p
                      WHERE (p.aggregate_id, p.status) >= (o.aggregate_id, 'PROCESSING')
                      ORDER BY p.aggregate_id, p.status, p.seq
                      LIMIT 1), FALSE)""";

    static final String PG_LOCK_PENDING_HEADS_SQL_DEAD_BLOCKS =
            PG_LOCK_PENDING_HEADS_TEMPLATE.formatted("DEAD", PG_PROCESSING_PROBE);
    static final String PG_LOCK_PENDING_HEADS_SQL_DEAD_ALLOWS =
            PG_LOCK_PENDING_HEADS_TEMPLATE.formatted("FAILED", PG_PROCESSING_PROBE);

    // All chain tails of a claim in one statement: the first K PENDING rows of each head's
    // aggregate, read off idx_outbox_aggregate_seq and numbered from 1, the head. A row skipped by
    // SKIP LOCKED shows up as a missing number, and the repository cuts the chain there. The probe
    // may run past those rows, which the outer filter drops. "o.status || ''" can't be an index
    // condition, which keeps the planner on the primary key.
    static final String PG_LOCK_PENDING_TAILS_SQL = """
            SELECT o.id, t.aggregate_id, t.rn
            FROM unnest(CAST(? AS VARCHAR[])) AS a(aggregate_id)
            CROSS JOIN LATERAL (
                SELECT x.id, x.aggregate_id, x.status,
                       ROW_NUMBER() OVER (ORDER BY x.aggregate_id, x.status, x.seq) AS rn
                FROM (SELECT id, aggregate_id, status, seq
                      FROM outbox_events
                      WHERE (aggregate_id, status) >= (a.aggregate_id, 'PENDING')
                      ORDER BY aggregate_id, status, seq
                      LIMIT ?) x
            ) t
            JOIN outbox_events o ON o.id = t.id
            WHERE t.aggregate_id = a.aggregate_id
              AND t.status = 'PENDING'
              AND t.rn >= 2
              AND o.status || '' = 'PENDING'
            ORDER BY t.aggregate_id, t.rn
            FOR UPDATE OF o SKIP LOCKED
            """;

    // The FAILED counterpart. The first probe requires the aggregate's earliest FAILED row, due or
    // not, so that a later event can't overtake one waiting for its retry. In created_at order,
    // because only idx_outbox_status_created serves both the walk's filter and its order.
    private static final String PG_LOCK_FAILED_TEMPLATE = """
            SELECT o.id
            FROM outbox_events o
            WHERE o.status = 'FAILED'
              AND o.retry_count < ?
              AND o.next_retry_at <= ?
              AND (SELECT f.status = 'FAILED' AND f.seq = o.seq
                   FROM outbox_events f
                   WHERE (f.aggregate_id, f.status) >= (o.aggregate_id, '%1$s')
                   ORDER BY f.aggregate_id, f.status, f.seq
                   LIMIT 1)
              AND NOT %2$s
            ORDER BY o.created_at ASC
            LIMIT ?
            FOR UPDATE OF o SKIP LOCKED
            """;

    static final String PG_LOCK_FAILED_SQL_DEAD_BLOCKS =
            PG_LOCK_FAILED_TEMPLATE.formatted("DEAD", PG_PROCESSING_PROBE);
    static final String PG_LOCK_FAILED_SQL_DEAD_ALLOWS =
            PG_LOCK_FAILED_TEMPLATE.formatted("FAILED", PG_PROCESSING_PROBE);

    // Leases every claimed row in one statement. They are already locked by this transaction, so
    // the status guard is only a safeguard. CONCAT keeps any index from serving it and leaves the
    // primary key as the only way in: with stale statistics, a plain "status = '...'" walks every
    // PENDING row through idx_outbox_status_created, comparing each with the id list.
    static final String CLAIM_PENDING_SQL_PREFIX = """
            UPDATE outbox_events
            SET status       = 'PROCESSING',
                locked_until = ?,
                locked_by    = ?
            WHERE CONCAT(status, '') = 'PENDING'
              AND id IN (
            """;

    static final String CLAIM_FAILED_SQL_PREFIX = """
            UPDATE outbox_events
            SET status       = 'PROCESSING',
                locked_until = ?,
                locked_by    = ?
            WHERE CONCAT(status, '') = 'FAILED'
              AND retry_count < ?
              AND id IN (
            """;

    static final String SELECT_BY_IDS_PREFIX = "SELECT * FROM outbox_events WHERE id IN (";

    // Browse pages, without locks. "id ASC" keeps the order stable when timestamps tie, so that
    // pages neither skip nor repeat an event.
    static final String SELECT_BY_STATUS_PAGE_SQL = """
            SELECT * FROM outbox_events
            WHERE status = ?
            ORDER BY created_at ASC, id ASC
            LIMIT ? OFFSET ?
            """;

    static final String SELECT_FAILED_PAGE_SQL = """
            SELECT * FROM outbox_events
            WHERE status = ?
            ORDER BY next_retry_at ASC, id ASC
            LIMIT ? OFFSET ?
            """;

    static final String COUNT_BY_STATUS_SQL = """
            SELECT COUNT(*) FROM outbox_events WHERE status = ?
            """;

    // A chain is published in the order loadByIds() returns it.
    static final String ORDER_BY_SEQ_SUFFIX = " ORDER BY seq ASC";

    // The locked_by guard prevents a lost update: an instance whose lease expired mid-publish must
    // not overwrite the result of the instance that re-claimed the row. IS NULL admits rows nobody
    // holds a lease on.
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

    // Only from DEAD, with a fresh set of attempts.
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

    // One batch per statement. The derived table is for MySQL, which rejects a subquery on the
    // table a DELETE targets.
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

    static final String BACKLOG_STATS_SQL = """
            SELECT status, COUNT(*) AS cnt, MIN(created_at) AS oldest_created_at
            FROM outbox_events
            WHERE status IN ('PENDING', 'FAILED', 'DEAD')
            GROUP BY status
            """;

    // PENDING events held back by a FAILED (or, with dead-blocks-aggregate, DEAD) event of their
    // aggregate. "%s" is the blocking status list.
    private static final String BLOCKED_BACKLOG_TEMPLATE = """
            SELECT COUNT(DISTINCT p.aggregate_id) AS blocked_aggregates, COUNT(*) AS blocked_pending
            FROM (SELECT DISTINCT aggregate_id FROM outbox_events WHERE status IN (%s)) b
            JOIN outbox_events p ON p.aggregate_id = b.aggregate_id
            WHERE p.status = 'PENDING'
            """;
    static final String BLOCKED_BACKLOG_SQL_DEAD_BLOCKS = BLOCKED_BACKLOG_TEMPLATE.formatted("'FAILED', 'DEAD'");
    static final String BLOCKED_BACKLOG_SQL_DEAD_ALLOWS = BLOCKED_BACKLOG_TEMPLATE.formatted("'FAILED'");

    // PostgreSQL: the same numbers with one row-value probe per blocking aggregate. With stale
    // statistics the join above scans every PENDING row per blocking aggregate.
    private static final String PG_BLOCKED_BACKLOG_TEMPLATE = """
            SELECT COUNT(*) AS blocked_aggregates, COALESCE(SUM(n.pending), 0) AS blocked_pending
            FROM (SELECT DISTINCT aggregate_id FROM outbox_events WHERE status IN (%s)) b
            CROSS JOIN LATERAL (
                SELECT COUNT(*) AS pending
                FROM outbox_events p
                WHERE (p.aggregate_id, p.status) >= (b.aggregate_id, 'PENDING')
                  AND (p.aggregate_id, p.status) <= (b.aggregate_id, 'PENDING')
            ) n
            WHERE n.pending > 0
            """;
    static final String PG_BLOCKED_BACKLOG_SQL_DEAD_BLOCKS = PG_BLOCKED_BACKLOG_TEMPLATE.formatted("'FAILED', 'DEAD'");
    static final String PG_BLOCKED_BACKLOG_SQL_DEAD_ALLOWS = PG_BLOCKED_BACKLOG_TEMPLATE.formatted("'FAILED'");

    // Stale-lease recovery in two steps, like a claim: one "UPDATE ... WHERE locked_until < ?" would
    // wait on the rows other instances have just claimed, and deadlock on MySQL/MariaDB. The reset's
    // status guard is non-indexable, like CLAIM_PENDING_SQL_PREFIX's.
    static final String LOCK_STALE_LOCKS_SQL = """
            SELECT id FROM outbox_events
            WHERE status = 'PROCESSING'
              AND locked_until < ?
            FOR UPDATE SKIP LOCKED
            """;

    static final String RECOVER_STALE_LOCKS_SQL_PREFIX = """
            UPDATE outbox_events
            SET status       = 'PENDING',
                locked_until = NULL,
                locked_by    = NULL
            WHERE CONCAT(status, '') = 'PROCESSING'
              AND id IN (
            """;

    static final String RELEASE_STALE_LOCKS_SQL = """
            UPDATE outbox_events
            SET status       = 'PENDING',
                locked_until = NULL,
                locked_by    = NULL
            WHERE status = 'PROCESSING'
              AND locked_by = ?
            """;

    // The auto-create counterpart of the migration scripts: the same columns and types. It leaves
    // out what only the scripts express portably, namely PostgreSQL's partial indexes, the status
    // constraint and created_at's default. It only creates a missing table, never alters one.
    //
    // Dialect-specific, filled in by createTableSql():
    // - {TS}: never MySQL's TIMESTAMP, which converts through the session time zone and ends in 2038.
    // - {PAYLOAD}: MySQL's TEXT stops at 64 KB.
    // - {SEQ_COLUMN}: an auto-incremented, unique column.
    static final String CREATE_TABLE_SQL = """
            CREATE TABLE IF NOT EXISTS outbox_events (
                id             VARCHAR(36)     PRIMARY KEY,
                event_type     VARCHAR(255)    NOT NULL,
                aggregate_type VARCHAR(255)    NOT NULL,
                aggregate_id   VARCHAR(255)    NOT NULL,
                payload        {PAYLOAD}       NOT NULL,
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

    // AUTO_INCREMENT must be a key, hence UNIQUE.
    static final String SEQ_COLUMN_MYSQL = "BIGINT NOT NULL AUTO_INCREMENT UNIQUE";
    static final String SEQ_COLUMN_STANDARD = "BIGINT GENERATED BY DEFAULT AS IDENTITY UNIQUE";

    static String createTableSql(Dialect dialect) {
        return CREATE_TABLE_SQL
                .replace("{TS}", switch (dialect) {
                    case POSTGRESQL -> "TIMESTAMPTZ";
                    case MYSQL -> "DATETIME(3)";
                    case OTHER -> "TIMESTAMP(3)";
                })
                .replace("{PAYLOAD}", dialect == Dialect.MYSQL ? "MEDIUMTEXT" : "TEXT")
                .replace("{SEQ_COLUMN}", dialect == Dialect.MYSQL ? SEQ_COLUMN_MYSQL : SEQ_COLUMN_STANDARD);
    }

    enum Dialect { POSTGRESQL, MYSQL, OTHER }

    // Plain CREATE INDEX, as MySQL has no IF NOT EXISTS for it: the repository checks the metadata.
    static final String CREATE_INDEX_SQL = """
            CREATE INDEX idx_outbox_status_created
            ON outbox_events(status, created_at)
            """;

    // Serves the cleanup of PUBLISHED events.
    static final String CREATE_PUBLISHED_AT_INDEX_SQL = """
            CREATE INDEX idx_outbox_published_at
            ON outbox_events(status, published_at)
            """;

    // Serves the FAILED claims' next_retry_at filter and the FAILED pages.
    static final String CREATE_NEXT_RETRY_AT_INDEX_SQL = """
            CREATE INDEX idx_outbox_status_next_retry_at
            ON outbox_events(status, next_retry_at)
            """;

    // Serves LOCK_STALE_LOCKS_SQL, which every instance runs every cycle.
    static final String CREATE_LOCKED_UNTIL_INDEX_SQL = """
            CREATE INDEX idx_outbox_status_locked_until
            ON outbox_events(status, locked_until)
            """;

    // Serves the per-aggregate checks of every claim query.
    static final String CREATE_AGGREGATE_SEQ_INDEX_SQL = """
            CREATE INDEX idx_outbox_aggregate_seq
            ON outbox_events(aggregate_id, status, seq)
            """;
}
