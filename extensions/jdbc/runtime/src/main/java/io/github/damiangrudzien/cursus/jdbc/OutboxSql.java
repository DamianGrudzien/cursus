package io.github.damiangrudzien.cursus.jdbc;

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
    // "Earliest" is by seq, a database-assigned, auto-incremented column, not by created_at:
    // created_at comes from the application's clock and can be skewed between instances or set by
    // the caller, which would reorder an aggregate's events. seq reflects insertion order, which
    // within one aggregate equals commit order as long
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
    // a missing index is only a warning, so a schema without idx_outbox_aggregate_seq still works.
    //
    // Two variants, selected once at construction time by JdbcOutboxRepository based on
    // quarkus.cursus.ordering.dead-blocks-aggregate: the DEAD-blocking one adds 'DEAD' to the NOT EXISTS
    // status list so a permanently-failed event keeps blocking its aggregate (preserving ordering
    // through a DEAD transition) until an operator resolves it; the non-blocking one trades that
    // guarantee for throughput. See OutboxConfig.Ordering's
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

    // Chain claiming (quarkus.cursus.ordering.max-events-per-aggregate > 1), step 1: exactly the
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

    // MySQL/MariaDB only, right after a PENDING claim locked its heads: those of the given ids
    // that are not their aggregate's claimable head - an earlier PENDING event or a blocking one
    // exists. InnoDB's FOR UPDATE reads the latest committed rows ("current read"), while the
    // claim's NOT EXISTS subqueries read the statement's snapshot. So a claim that ran while an
    // aggregate's events e1 and e2 committed one after the other could skip e1 (still locked by
    // its inserting transaction when the scan passed it), find e2 committed further on, and not
    // see e1 in its subqueries' snapshot - claiming e2 ahead of e1 (stress saturation on MariaDB:
    // 1-2 ordering violations per run). This statement takes a fresh snapshot (READ COMMITTED),
    // in which e1 is committed whenever e2 is - the application serializes an aggregate's writes.
    // PostgreSQL's FOR UPDATE scans the statement's snapshot only, so it never sees e2 there.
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
    // PostgreSQL claim queries: an ordered walk with index probes
    // -------------------------------------------------------------------------
    //
    // Why a separate set for PostgreSQL: every portable claim query above is a set of correlated
    // per-row checks (NOT EXISTS / earliest-per-aggregate), and how fast those run depends
    // entirely on the planner picking a per-aggregate index probe for them. It only does that
    // when its statistics roughly match reality. An outbox table's statistics are routinely far
    // off exactly when it matters: normally almost every row is PUBLISHED, so the planner believes
    // PENDING/FAILED rows are rare; when a broker outage or load spike suddenly creates tens of
    // thousands of them, and before autovacuum re-analyzes the table, it plans those checks as
    // scans of the whole (status, created_at) range per candidate row - quadratic. Measured on
    // 24k PENDING + 5.6k FAILED with stale statistics: 7.5 s (anti-join form) to 54 s (the
    // original "o.id = (SELECT ... LIMIT 1)" form) per claim, versus ~50 ms with fresh statistics.
    //
    // The queries below take no decision away from the indexes, so statistics have nothing to
    // get wrong:
    // - The outer query walks the claimable rows of one status in created_at order and stops at
    //   LIMIT. idx_outbox_status_created is the only index serving both its filter and its order,
    //   so whatever the estimates, the plan is that ordered walk.
    // - Every per-aggregate check is a scalar subquery with LIMIT 1 (never flattened into a join)
    //   whose WHERE is a row-value comparison on (aggregate_id, status) and whose ORDER BY is
    //   idx_outbox_aggregate_seq's columns: no other index can serve it, so it is one descent of
    //   that index per walked row. The schema scripts and auto-create both create that index.
    //
    // The cost is therefore the number of rows walked: about the batch size in an ordinary
    // backlog, more when the oldest rows belong to blocked aggregates or are a hot aggregate's
    // later events (~5-7 us per row walked past). Measured on PostgreSQL 16 with 300k PENDING,
    // stale or fresh statistics, custom or generic plans: 13-16 ms per claim. The CTEs these
    // queries replaced numbered every PENDING row per aggregate (one sort of the whole backlog),
    // so a claim cost O(backlog) - 36 ms at 10k PENDING, 879 ms at 300k - and the slower claims
    // let the backlog grow further: under sustained overload the stress cluster's throughput fell
    // from 6000 to ~1000 events/s. Walking past 100k rows of blocked aggregates takes ~0.8 s; the
    // CTEs took as long with stale statistics and over 60 s with fresh ones, once NOT IN over
    // 20k+ blocked aggregates no longer fitted a hashed subplan.
    //
    // The first probe starts at (aggregate_id, lowest blocking status) and returns the
    // aggregate's first row in (status, seq) order. That relies on the statuses sorting
    // DEAD < FAILED < PENDING < PROCESSING, which holds for upper-case ASCII words in every
    // collation. If that row is DEAD or FAILED the aggregate is blocked (a FAILED claim admits
    // its own status); otherwise it is the aggregate's earliest row of the claimed status, which
    // must be the walked row itself. With dead-blocks-aggregate off the probe starts at FAILED,
    // so DEAD rows sort before it and block nothing. PROCESSING sorts after PENDING, so it needs
    // a second probe.
    //
    // Concurrency: "o.status = '...'" is an index condition of the walk, and after SKIP LOCKED
    // locks a row that another transaction changed and committed after this statement's
    // snapshot, PostgreSQL re-evaluates it against the new row version - which is what stops a
    // claim from taking a row another instance has just claimed. The probes read the snapshot,
    // which is fine: a head that became PROCESSING elsewhere fails the recheck, and an aggregate
    // that got blocked after the snapshot got blocked by claiming exactly that head.
    //
    // "%s" is the lowest blocking status: 'DEAD' with quarkus.cursus.ordering.dead-blocks-aggregate,
    // 'FAILED' without.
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

    // All chain tails of one claim in one statement: per head's aggregate (a text[] parameter),
    // its first K PENDING rows read straight off idx_outbox_aggregate_seq (the same row-value
    // probe, so the cost is heads x K whatever the statistics say - not the aggregates' whole
    // backlog) and numbered from 1 (the locked head). A row skipped by SKIP LOCKED shows up as a
    // missing number, so JdbcOutboxRepository keeps, per aggregate, only the run 2, 3, ... up to
    // the first gap - the same no-gap rule as the portable path's double read. The probe may run
    // past the aggregate's PENDING rows into the next status or aggregate; those rows sort after
    // all of them, so they don't disturb the numbering and the outer filter drops them. The
    // recheck is written "o.status || ''" so that it can't be an index condition: with stale
    // statistics the planner would otherwise reach the rows through idx_outbox_status_created
    // instead of the primary key.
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

    // The FAILED counterpart of PG_LOCK_PENDING_HEADS_TEMPLATE: the walk over FAILED rows filters
    // on retry_count and next_retry_at, and the first probe requires the walked row to be the
    // aggregate's earliest FAILED row - due or not, so a later FAILED event of the same aggregate
    // can never overtake one still waiting for its retry. Created_at order, not next_retry_at:
    // only idx_outbox_status_created serves both the walk's filter and its order (with stale
    // statistics a next_retry_at order was planned as a filter over every FAILED row plus a sort).
    // "%s" as above.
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

    // Claiming binds the same lease/instanceId (and, for FAILED, maxRetryCount) to every row of
    // the batch, so all claimed ids are set to PROCESSING in a single UPDATE ... WHERE id IN (...)
    // rather than one round trip per row — completed dynamically by JdbcOutboxRepository since the
    // number of ids varies per cycle (see SELECT_BY_IDS_PREFIX for the same pattern). The status
    // guard is defense in depth, not load-bearing: these ids were already locked by this same
    // transaction's FOR UPDATE SKIP LOCKED, so no other transaction could have changed their
    // status in between. It is written "CONCAT(status, '') = '...'" so that no index can serve it
    // and the primary key is the only way in: as a plain "status = '...'", with statistics that
    // believe PENDING rows are rare, PostgreSQL ran this UPDATE as a walk of every PENDING row
    // through idx_outbox_status_created, comparing each with the whole id list - 1.2 s per claim
    // of 500 at 20k PENDING in the stress cluster, more than the claim query itself.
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

    // Back JdbcOutboxRepository.findByStatus(status, offset, limit) (OutboxAdministration) — a
    // browse/triage page, not a claim: no FOR UPDATE, so it never competes with OutboxProcessor
    // for a row. FAILED is ordered by next_retry_at (soonest retry first, what an operator wants to
    // see coming up), every other status by created_at (oldest first). "id ASC" as a tiebreaker:
    // without it, rows sharing the same timestamp (a real possibility at millisecond precision)
    // would sort in an unspecified order across calls, so an event could be skipped or repeated
    // between two pages.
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

    // Backs JdbcOutboxRepository.countByStatus(status).
    static final String COUNT_BY_STATUS_SQL = """
            SELECT COUNT(*) FROM outbox_events WHERE status = ?
            """;

    // Same per-aggregate order as the claim queries (seq): OutboxProcessor publishes a chain
    // (quarkus.cursus.ordering.max-events-per-aggregate > 1) in exactly the order loadByIds() returns it.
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

    // PostgreSQL: the same numbers, counted per blocking aggregate with the claim queries'
    // row-value probe on idx_outbox_aggregate_seq. With stale statistics (blocking aggregates
    // believed rare) PostgreSQL planned the join above as a scan of every PENDING row per blocking
    // aggregate: over 60 s for 20k of them, where this takes ~0.15 s (~1 s for 300k).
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

    // Stale-lease recovery in two steps, like a claim: lock the expired leases with SKIP LOCKED,
    // then reset exactly those by id. One "UPDATE ... WHERE status = 'PROCESSING' AND
    // locked_until < ?" - what every instance runs at the start of every cycle - waited on the
    // PROCESSING rows other instances' claims had just locked, and on MySQL/MariaDB those waits
    // deadlocked (81 of 82 deadlocks in a stress run, each aborting the scheduled run). The reset's
    // status guard is non-indexable for the same reason as CLAIM_PENDING_SQL_PREFIX's.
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

    // -------------------------------------------------------------------------
    // DDL
    // -------------------------------------------------------------------------

    // The auto-create counterpart of the Flyway/Liquibase scripts under
    // extensions/jdbc/runtime/src/main/resources/db: the same columns with the same types (a
    // table must not behave differently depending on how it was created), the same unique seq and
    // an index for every query. What it leaves out is what only the scripts can express portably
    // or what the library never relies on: PostgreSQL's partial indexes (the full (status, ...)
    // indexes below serve the same queries), the status CHECK constraint (MySQL scripts: an ENUM)
    // and created_at's default (the library always sets it). Auto-create only ever creates a
    // missing table — it never alters an existing one; later schema changes ship as migration
    // scripts only.
    //
    // Dialect-specific in three places, filled in by createTableSql():
    // - {TS}: TIMESTAMPTZ on PostgreSQL; DATETIME(3) on MySQL/MariaDB — never MySQL's
    //   TIMESTAMP, which converts through the session time zone and ends in 2038 (a long retry
    //   backoff can already compute next_retry_at past that); TIMESTAMP(3) elsewhere. Values are
    //   written and read through a UTC Calendar either way (JdbcOutboxRepository.utcCalendar()).
    // - {PAYLOAD}: MEDIUMTEXT (16 MB) on MySQL/MariaDB, where TEXT stops at 64 KB; TEXT elsewhere.
    // - {SEQ_COLUMN}: see SEQ_COLUMN_* below.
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
                .replace("{PAYLOAD}", dialect == Dialect.MYSQL ? "MEDIUMTEXT" : "TEXT")
                .replace("{SEQ_COLUMN}", dialect == Dialect.MYSQL ? SEQ_COLUMN_MYSQL : SEQ_COLUMN_STANDARD);
    }

    enum Dialect { POSTGRESQL, MYSQL, OTHER }

    // No "IF NOT EXISTS": MySQL 8.x doesn't support it on CREATE INDEX (MariaDB-only extension;
    // see the MySQL Flyway script for the same issue). JdbcOutboxRepository.createTableIfNotExists()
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
    // auto-create keeps its index DDL dialect-agnostic, and MySQL has no partial indexes at all;
    // the Flyway/Liquibase migrations give PostgreSQL consumers the more targeted partial version
    // instead. Same "IF NOT EXISTS" caveat as CREATE_INDEX_SQL above.
    static final String CREATE_NEXT_RETRY_AT_INDEX_SQL = """
            CREATE INDEX idx_outbox_status_next_retry_at
            ON outbox_events(status, next_retry_at)
            """;

    // Supports LOCK_STALE_LOCKS_SQL (WHERE status = 'PROCESSING' AND locked_until < ?), which every
    // instance runs at the start of every cycle. Same name and columns as the MySQL script's index;
    // the PostgreSQL script has a partial one on locked_until instead. Same "IF NOT EXISTS" caveat.
    static final String CREATE_LOCKED_UNTIL_INDEX_SQL = """
            CREATE INDEX idx_outbox_status_locked_until
            ON outbox_events(status, locked_until)
            """;

    // Serves the per-aggregate predicates of every claim query straight off the index: the
    // NOT EXISTS (... status IN (...)) blocker and the earlier-PENDING check (e3.seq < o.seq) on
    // PENDING, the earliest-FAILED subquery (ORDER BY seq LIMIT 1), and the chain tail query
    // (seq > ? ORDER BY seq); its (aggregate_id, status) prefix also covers every query that only
    // filters by aggregate and status. Same "IF NOT EXISTS" caveat as CREATE_INDEX_SQL above.
    static final String CREATE_AGGREGATE_SEQ_INDEX_SQL = """
            CREATE INDEX idx_outbox_aggregate_seq
            ON outbox_events(aggregate_id, status, seq)
            """;
}
