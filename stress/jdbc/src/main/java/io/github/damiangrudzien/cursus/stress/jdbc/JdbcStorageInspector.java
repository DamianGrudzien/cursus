package io.github.damiangrudzien.cursus.stress.jdbc;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.agroal.api.AgroalDataSource;
import io.github.damiangrudzien.cursus.stress.shop.Shop;
import io.github.damiangrudzien.cursus.stress.shop.StressEvents;
import io.github.damiangrudzien.cursus.stress.storage.StorageInspector;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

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

/**
 * The report's view of a JDBC database (PostgreSQL, MySQL or MariaDB): the library's
 * {@code outbox_events} and the shop tables.
 */
@ApplicationScoped
public class JdbcStorageInspector implements StorageInspector {

    @Inject
    AgroalDataSource dataSource;

    @Inject
    ObjectMapper objectMapper;

    @ConfigProperty(name = "quarkus.datasource.db-kind")
    String dbKind;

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
            // The pooled connection goes back with its own isolation level (MySQL's default is
            // REPEATABLE READ, PostgreSQL's READ COMMITTED), not one this method picked.
            int isolation = c.getTransactionIsolation();
            c.setAutoCommit(false);
            c.setReadOnly(true);
            c.setTransactionIsolation(Connection.TRANSACTION_REPEATABLE_READ);
            try {
                return snapshot(c, now);
            } finally {
                c.rollback();
                c.setAutoCommit(true);
                c.setReadOnly(false);
                c.setTransactionIsolation(isolation);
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

    private Snapshot snapshot(Connection c, Instant now) throws SQLException {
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
        List<String> mismatches = new ArrayList<>(mismatches(c, "shop_order", "id", Shop.ORDER_AGGREGATE));
        mismatches.addAll(mismatches(c, "inventory_item", "sku", Shop.INVENTORY_AGGREGATE));
        return new Snapshot(backlog, publishedLastMinute, blockedBehindDead, orderMutations, orderOutboxRows,
                inventoryMutations, inventoryOutboxRows, mismatches);
    }

    /**
     * Up to 20 aggregates whose business-side event_seq differs from their number of outbox rows
     * (or that have outbox rows but no business row), with their outbox rows. Compared in the
     * database, portable SQL.
     */
    private List<String> mismatches(Connection c, String table, String idColumn, String aggregateType)
            throws SQLException {
        String counts = "(SELECT aggregate_id, count(*) AS n FROM outbox_events WHERE aggregate_type = ? "
                + "GROUP BY aggregate_id)";
        String sql = """
                SELECT * FROM (
                  SELECT b.%2$s AS id, b.event_seq AS event_seq, coalesce(o.n, 0) AS n FROM %1$s b
                  LEFT JOIN %3$s o ON o.aggregate_id = b.%2$s
                  WHERE b.event_seq <> coalesce(o.n, 0)
                  UNION ALL
                  SELECT o.aggregate_id, NULL, o.n FROM %3$s o
                  WHERE NOT EXISTS (SELECT 1 FROM %1$s b WHERE b.%2$s = o.aggregate_id)
                ) m LIMIT 20
                """.formatted(table, idColumn, counts);
        List<String> result = new ArrayList<>();
        Map<String, String> summaries = new LinkedHashMap<>();
        try (PreparedStatement ps = c.prepareStatement(sql)) {
            ps.setString(1, aggregateType);
            ps.setString(2, aggregateType);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    long seq = rs.getLong(2);
                    String eventSeq = rs.wasNull() ? "none" : String.valueOf(seq);
                    summaries.put(rs.getString(1), "eventSeq=" + eventSeq + ", outbox rows=" + rs.getLong(3));
                }
            }
        }
        for (Map.Entry<String, String> mismatch : summaries.entrySet()) {
            result.add(aggregateType + " " + mismatch.getKey() + ": " + mismatch.getValue()
                    + " [" + String.join(", ", outboxRows(c, aggregateType, mismatch.getKey())) + "]");
        }
        return result;
    }

    private List<String> outboxRows(Connection c, String aggregateType, String aggregateId) throws SQLException {
        List<String> rows = new ArrayList<>();
        try (PreparedStatement ps = c.prepareStatement("""
                SELECT event_type, status, headers, created_at FROM outbox_events
                WHERE aggregate_type = ? AND aggregate_id = ? ORDER BY seq
                """)) {
            ps.setString(1, aggregateType);
            ps.setString(2, aggregateId);
            try (ResultSet rs = ps.executeQuery()) {
                while (rs.next()) {
                    rows.add(rs.getString(1) + "/" + rs.getString(2) + "@" + sourceInstance(rs.getString(3))
                            + " " + rs.getTimestamp(4).toInstant());
                }
            }
        }
        return rows;
    }

    private String sourceInstance(String headers) {
        try {
            Map<?, ?> parsed = headers == null ? Map.of() : objectMapper.readValue(headers, Map.class);
            Object instance = parsed.get(StressEvents.HEADER_SOURCE_INSTANCE);
            return instance == null ? "?" : instance.toString();
        } catch (JsonProcessingException e) {
            return "?";
        }
    }

    @Override
    public void forEachOutboxEvent(Consumer<OutboxRow> action) {
        boolean postgres = Dialect.of(dbKind) == Dialect.POSTGRESQL;
        try (Connection c = dataSource.getConnection()) {
            c.setAutoCommit(false); // the PostgreSQL driver only streams with a fetch size inside a transaction
            try (Statement s = c.createStatement()) {
                // MySQL Connector/J streams row by row only with Integer.MIN_VALUE; MariaDB takes any size.
                s.setFetchSize(postgres || "mariadb".equals(dbKind) ? 5000 : Integer.MIN_VALUE);
                // Binary order, as the verifier's events are walked in (see StorageInspector).
                try (ResultSet rs = s.executeQuery("SELECT id, status, published_at FROM outbox_events ORDER BY "
                        + (postgres ? "id COLLATE \"C\"" : "CAST(id AS BINARY)"))) {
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
            for (String table : List.of("outbox_events", "shop_order", "inventory_item")) {
                s.execute("TRUNCATE TABLE " + table);
            }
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
