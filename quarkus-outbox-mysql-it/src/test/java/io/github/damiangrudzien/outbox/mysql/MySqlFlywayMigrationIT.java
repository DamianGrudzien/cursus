package io.github.damiangrudzien.outbox.mysql;

import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.JdbcDatabaseContainer;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;

/**
 * Runs the library's MySQL Flyway scripts ({@code db/flyway/mysql}) against a real MySQL 8.4 (or
 * MariaDB 11.4, see {@link QuarkusTestResMySQL}) —
 * the path consumers with {@code quarkus.outbox.jdbc.auto-create-table=false} take, which the Quarkus-based
 * tests (auto-create) never touch. Migrates to V6, inserts a backlog, then applies the rest, so
 * V7's seq backfill is checked on real data, not an empty table. Plain JUnit, no Quarkus: Flyway
 * only needs a JDBC URL.
 */
class MySqlFlywayMigrationIT {

    private static JdbcDatabaseContainer<?> mysql;

    @BeforeAll
    static void start() {
        mysql = QuarkusTestResMySQL.newContainer();
        mysql.start();
    }

    @AfterAll
    static void stop() {
        if (mysql != null) {
            mysql.stop();
        }
    }

    @Test
    void migrationsApplyInOrderAndV7NumbersAnExistingBacklogByCreatedAt() throws SQLException {
        flyway("6").migrate();

        try (Connection connection = connect();
             PreparedStatement ps = connection.prepareStatement(
                     "INSERT INTO outbox_events (id, event_type, aggregate_type, aggregate_id, payload, status, created_at) "
                             + "VALUES (?, 'E', 'A', 'agg-1', '{}', 'PENDING', ?)")) {
            // Inserted in reverse order of created_at: V7 must number by the old ordering key.
            String[][] rows = {{"M-3", "2026-01-01 00:00:03.000"}, {"M-1", "2026-01-01 00:00:01.000"},
                    {"M-2", "2026-01-01 00:00:02.000"}};
            for (String[] row : rows) {
                ps.setString(1, row[0]);
                ps.setString(2, row[1]);
                ps.executeUpdate();
            }
        }

        flyway(null).migrate();

        try (Connection connection = connect(); Statement stmt = connection.createStatement()) {
            Assertions.assertEquals(List.of("M-1", "M-2", "M-3"),
                    column(stmt, "SELECT id FROM outbox_events WHERE aggregate_id = 'agg-1' ORDER BY seq"));

            stmt.executeUpdate("INSERT INTO outbox_events (id, event_type, aggregate_type, aggregate_id, payload, status, created_at) "
                    + "VALUES ('M-4', 'E', 'A', 'agg-1', '{}', 'PENDING', '2020-01-01 00:00:00.000')");
            Assertions.assertEquals(List.of("M-1", "M-2", "M-3", "M-4"),
                    column(stmt, "SELECT id FROM outbox_events WHERE aggregate_id = 'agg-1' ORDER BY seq"),
                    "AUTO_INCREMENT must continue above the backfilled values");

            List<String> indexes = column(stmt, "SELECT DISTINCT index_name FROM information_schema.statistics "
                    + "WHERE table_schema = DATABASE() AND table_name = 'outbox_events'");
            Assertions.assertTrue(indexes.contains("idx_outbox_aggregate_seq"), indexes.toString());
            Assertions.assertFalse(indexes.contains("idx_outbox_aggregate_order"), indexes.toString());
            Assertions.assertFalse(indexes.contains("idx_outbox_aggregate_status"), indexes.toString());

            Assertions.assertEquals(List.of("datetime(3)"), column(stmt, "SELECT DISTINCT column_type FROM information_schema.columns "
                    + "WHERE table_schema = DATABASE() AND table_name = 'outbox_events' "
                    + "AND column_name IN ('created_at', 'published_at', 'locked_until', 'next_retry_at')"));
        }
    }

    private static Flyway flyway(String target) {
        var config = Flyway.configure()
                .dataSource(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword())
                .locations("classpath:db/flyway/mysql");
        if (target != null) {
            config.target(target);
        }
        return config.load();
    }

    private static Connection connect() throws SQLException {
        return DriverManager.getConnection(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
    }

    private static List<String> column(Statement stmt, String sql) throws SQLException {
        List<String> values = new ArrayList<>();
        try (ResultSet rs = stmt.executeQuery(sql)) {
            while (rs.next()) {
                values.add(rs.getString(1));
            }
        }
        return values;
    }
}
