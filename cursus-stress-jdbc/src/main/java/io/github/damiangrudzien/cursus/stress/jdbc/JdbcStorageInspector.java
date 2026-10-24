package io.github.damiangrudzien.cursus.stress.jdbc;

import io.agroal.api.AgroalDataSource;
import io.github.damiangrudzien.cursus.stress.shop.Shop;
import io.github.damiangrudzien.cursus.stress.storage.StorageInspector;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;

import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.sql.Timestamp;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;

/** The report's view of PostgreSQL: the library's {@code outbox_events} and the shop tables. */
@ApplicationScoped
public class JdbcStorageInspector implements StorageInspector {

    @Inject
    AgroalDataSource dataSource;

    @Override
    public Backlog backlog() {
        try (Connection c = dataSource.getConnection()) {
            return backlog(c);
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot read the outbox backlog", e);
        }
    }

    @Override
    public Snapshot snapshot(Instant now) {
        try (Connection c = dataSource.getConnection()) {
            // One REPEATABLE READ snapshot for every number below (see StorageInspector.snapshot).
            c.setAutoCommit(false);
            c.setReadOnly(true);
            c.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            try {
                return snapshot(c, now);
            } finally {
                c.rollback();
                c.setAutoCommit(true);
                c.setReadOnly(false);
                c.setTransactionIsolation(Connection.TRANSACTION_READ_COMMITTED);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot read the storage snapshot", e);
        }
    }

    private static Backlog backlog(Connection c) throws SQLException {
        Map<String, Long> byStatus = new LinkedHashMap<>();
        STATUSES.forEach(status -> byStatus.put(status, 0L));
        try (Statement s = c.createStatement();
             ResultSet rs = s.executeQuery("SELECT status, count(*) FROM outbox_events GROUP BY status")) {
            while (rs.next()) {
                byStatus.put(rs.getString(1), rs.getLong(2));
            }
        }
        Timestamp oldest;
        try (Statement s = c.createStatement();
             ResultSet rs = s.executeQuery(
                     "SELECT min(created_at) FROM outbox_events WHERE status IN ('PENDING', 'PROCESSING', 'FAILED')")) {
            rs.next();
            oldest = rs.getTimestamp(1);
        }
        return new Backlog(byStatus, oldest == null ? null : oldest.toInstant());
    }

    private static Snapshot snapshot(Connection c, Instant now) throws SQLException {
        Backlog backlog = backlog(c);
        long publishedLastMinute = count(c,
                "SELECT count(*) FROM outbox_events WHERE status = 'PUBLISHED' AND published_at > ?",
                Timestamp.from(now.minusSeconds(60)));
        long blockedBehindDead = count(c, """
                SELECT count(*) FROM outbox_events o
                WHERE o.status IN ('PENDING', 'FAILED')
                  AND EXISTS (SELECT 1 FROM outbox_events d
                              WHERE d.aggregate_id = o.aggregate_id AND d.aggregate_type = o.aggregate_type
                                AND d.status = 'DEAD')
                """);

        long orderMutations = count(c, "SELECT coalesce(sum(event_seq), 0) FROM shop_order");
        long orderOutboxRows = count(c, "SELECT count(*) FROM outbox_events WHERE aggregate_type = ?",
                Shop.ORDER_AGGREGATE);
        long inventoryMutations = count(c, "SELECT coalesce(sum(event_seq), 0) FROM inventory_item");
        long inventoryOutboxRows = count(c, "SELECT count(*) FROM outbox_events WHERE aggregate_type = ?",
                Shop.INVENTORY_AGGREGATE);
        List<String> mismatches = new ArrayList<>();
        if (orderMutations != orderOutboxRows) {
            mismatches.addAll(mismatches(c, "shop_order", "id", Shop.ORDER_AGGREGATE));
        }
        if (inventoryMutations != inventoryOutboxRows) {
            mismatches.addAll(mismatches(c, "inventory_item", "sku", Shop.INVENTORY_AGGREGATE));
        }
        return new Snapshot(backlog, publishedLastMinute, blockedBehindDead, orderMutations, orderOutboxRows,
                inventoryMutations, inventoryOutboxRows, mismatches);
    }

    /** Aggregates whose business-side event_seq differs from their number of outbox rows. */
    private static List<String> mismatches(Connection c, String table, String idColumn, String aggregateType)
            throws SQLException {
        String sql = """
                SELECT coalesce(b.%2$s, e.aggregate_id), b.event_seq, coalesce(e.n, 0), e.types
                FROM %1$s b
                FULL OUTER JOIN (SELECT aggregate_id, count(*) AS n,
                                        string_agg(event_type || '/' || status || '@' || coalesce(headers::json->>'x-source-instance', '?')
                                                   || ' ' || created_at, ', ' ORDER BY seq) AS types
                                 FROM outbox_events WHERE aggregate_type = ? GROUP BY aggregate_id) e
                  ON e.aggregate_id = b.%2$s
                WHERE b.event_seq IS DISTINCT FROM coalesce(e.n, 0)
                LIMIT 20
                """.formatted(table, idColumn);
        List<String> result = new ArrayList<>();
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, aggregateType);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    Object seq = rs.getObject(2);
                    result.add(aggregateType + " " + rs.getString(1) + ": eventSeq=" + (seq == null ? "none" : seq)
                            + ", outbox rows=" + rs.getLong(3) + " [" + (rs.getString(4) == null ? "" : rs.getString(4)) + "]");
                }
            }
        }
        return result;
    }

    @Override
    public void forEachOutboxEvent(Consumer<OutboxRow> action) {
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false); // the PostgreSQL driver only streams with a fetch size inside a transaction
            try (Statement s = c.createStatement()) {
                s.setFetchSize(5000);
                try (ResultSet rs = s.executeQuery(
                        "SELECT id, status, published_at FROM outbox_events ORDER BY id COLLATE \"C\"")) {
                    while (rs.next()) {
                        Timestamp publishedAt = rs.getTimestamp(3);
                        action.accept(new OutboxRow(rs.getString(1), rs.getString(2),
                                publishedAt == null ? null : publishedAt.toInstant()));
                    }
                }
            } finally {
                c.rollback();
                c.setAutoCommit(true);
            }
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot read the outbox events", e);
        }
    }

    @Override
    public void reset() {
        try (Connection c = dataSource.getConnection(); Statement s = c.createStatement()) {
            s.execute("TRUNCATE outbox_events, shop_order, inventory_item");
        } catch (SQLException e) {
            throw new IllegalStateException("Cannot reset the storage", e);
        }
    }

    private static long count(Connection c, String sql, Object... params) throws SQLException {
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            for (int i = 0; i < params.length; i++) {
                ps.setObject(i + 1, params[i]);
            }
            try (ResultSet rs = ps.executeQuery()) {
                rs.next();
                return rs.getLong(1);
            }
        }
    }
}
