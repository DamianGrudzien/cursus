package io.github.damiangrudzien.cursus.mysql;

import io.github.damiangrudzien.cursus.jdbc.internal.JdbcOutboxSchema;
import liquibase.Scope;
import liquibase.command.CommandScope;
import liquibase.command.core.UpdateCommandStep;
import liquibase.command.core.helpers.DbUrlConnectionArgumentsCommandStep;
import liquibase.database.Database;
import liquibase.database.DatabaseFactory;
import liquibase.database.jvm.JdbcConnection;
import liquibase.resource.ClassLoaderResourceAccessor;
import org.flywaydb.core.Flyway;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.Assertions;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.containers.JdbcDatabaseContainer;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * The library's MySQL schema three ways against a real MySQL 8.4 (or MariaDB 11.4, see
 * {@link QuarkusTestResMySQL}): the Flyway script ({@code db/flyway/mysql}), the Liquibase
 * changelog and auto-create must each produce the same, complete schema. Plain JUnit, no Quarkus:
 * all three only need a JDBC connection.
 */
class MySqlMigrationScriptsIT {

    private static final String SCHEMA_COLUMNS_SQL = "SELECT column_name, column_type, is_nullable, extra, "
            + "column_default, collation_name FROM information_schema.columns WHERE table_schema = DATABASE() AND table_name = 'outbox_events' "
            + "ORDER BY column_name";
    private static final String SCHEMA_INDEXES_SQL = "SELECT index_name, seq_in_index, column_name, non_unique "
            + "FROM information_schema.statistics WHERE table_schema = DATABASE() AND table_name = 'outbox_events' "
            + "ORDER BY index_name, seq_in_index";
    private static final String SCHEMA_TABLE_SQL = "SELECT engine, table_collation, row_format "
            + "FROM information_schema.tables WHERE table_schema = DATABASE() AND table_name = 'outbox_events'";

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
    void flywayLiquibaseAndAutoCreateProduceTheSameCompleteSchema() throws Exception {
        Flyway.configure()
                .dataSource(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword())
                .locations("classpath:db/flyway/mysql")
                .load()
                .migrate();
        List<String> flywayColumns = query(SCHEMA_COLUMNS_SQL);
        List<String> flywayIndexes = query(SCHEMA_INDEXES_SQL);
        List<String> flywayTable = query(SCHEMA_TABLE_SQL);
        assertCompleteSchema(flywayColumns, flywayIndexes);
        assertSeqFollowsInsertionOrder();

        execute("DROP TABLE outbox_events");
        execute("DROP TABLE flyway_schema_history");
        liquibaseUpdate();

        Assertions.assertEquals(flywayColumns, query(SCHEMA_COLUMNS_SQL), "columns differ between Flyway and Liquibase");
        Assertions.assertEquals(flywayIndexes, query(SCHEMA_INDEXES_SQL), "indexes differ between Flyway and Liquibase");
        Assertions.assertEquals(flywayTable, query(SCHEMA_TABLE_SQL), "table options differ between Flyway and Liquibase");

        execute("DROP TABLE outbox_events");
        autoCreate();
        Assertions.assertEquals(flywayColumns, query(SCHEMA_COLUMNS_SQL), "columns differ between Flyway and auto-create");
        Assertions.assertEquals(flywayIndexes, query(SCHEMA_INDEXES_SQL), "indexes differ between Flyway and auto-create");
        Assertions.assertEquals(flywayTable, query(SCHEMA_TABLE_SQL), "table options differ between Flyway and auto-create");

        // Over an existing table: a no-op, apart from recreating a missing index.
        execute("DROP INDEX idx_outbox_aggregate_seq ON outbox_events");
        autoCreate();
        Assertions.assertEquals(flywayIndexes, query(SCHEMA_INDEXES_SQL), "a missing index was not recreated");
        Assertions.assertEquals(flywayColumns, query(SCHEMA_COLUMNS_SQL));
    }

    private static void autoCreate() throws SQLException {
        try (Connection connection = connect()) {
            JdbcOutboxSchema.createIfMissing(connection);
        }
    }

    private static void assertCompleteSchema(List<String> columns, List<String> indexes) {
        String all = String.join("\n", columns);
        for (String column : List.of("created_at", "published_at", "locked_until", "next_retry_at")) {
            Assertions.assertTrue(all.contains(column + " | datetime(3)"), column + " is not DATETIME(3):\n" + all);
        }
        Assertions.assertTrue(all.contains("payload | mediumtext | NO"), all);
        Assertions.assertTrue(all.contains("status | enum('PENDING','PROCESSING','PUBLISHED','FAILED','DEAD') | NO"), all);
        Assertions.assertTrue(columns.stream().anyMatch(c -> c.startsWith("seq | bigint") && c.contains("| auto_increment |")), all);

        List<String> names = indexes.stream().map(i -> i.substring(0, i.indexOf(" |"))).distinct().toList();
        Assertions.assertEquals(List.of("idx_outbox_aggregate_seq", "idx_outbox_published_at", "idx_outbox_status_created",
                "idx_outbox_status_locked_until", "idx_outbox_status_next_retry_at", "PRIMARY", "uk_outbox_events_seq"),
                names.stream().sorted(String.CASE_INSENSITIVE_ORDER).toList());
    }

    // seq, not created_at, is an aggregate's delivery order: rows inserted with created_at running
    // backwards must still come back in insertion order.
    private static void assertSeqFollowsInsertionOrder() throws SQLException {
        for (Map.Entry<String, String> row : List.of(Map.entry("M-1", "2026-01-01 00:00:03.000"),
                Map.entry("M-2", "2026-01-01 00:00:02.000"), Map.entry("M-3", "2026-01-01 00:00:01.000"))) {
            execute("INSERT INTO outbox_events (id, event_type, aggregate_type, aggregate_id, payload, created_at) "
                    + "VALUES ('" + row.getKey() + "', 'E', 'A', 'agg-1', '{}', '" + row.getValue() + "')");
        }
        Assertions.assertEquals(List.of("M-1", "M-2", "M-3"),
                query("SELECT id FROM outbox_events WHERE aggregate_id = 'agg-1' ORDER BY seq"));

        // created_at's default is UTC whatever the session's time zone.
        try (Connection connection = connect(); Statement stmt = connection.createStatement()) {
            stmt.execute("SET time_zone = '+05:00'");
            stmt.execute("INSERT INTO outbox_events (id, event_type, aggregate_type, aggregate_id, payload) "
                    + "VALUES ('M-4', 'E', 'A', 'agg-2', '{}')");
        }
        Assertions.assertEquals(List.of("1"), query("SELECT ABS(TIMESTAMPDIFF(SECOND, created_at, UTC_TIMESTAMP())) < 60 "
                + "FROM outbox_events WHERE id = 'M-4'"));
    }

    private static void liquibaseUpdate() throws Exception {
        try (Connection connection = connect()) {
            Database database = DatabaseFactory.getInstance()
                    .findCorrectDatabaseImplementation(new JdbcConnection(connection));
            Scope.child(Scope.Attr.resourceAccessor.name(), new ClassLoaderResourceAccessor(), () ->
                    new CommandScope(UpdateCommandStep.COMMAND_NAME)
                            .addArgumentValue(DbUrlConnectionArgumentsCommandStep.DATABASE_ARG, database)
                            .addArgumentValue(UpdateCommandStep.CHANGELOG_FILE_ARG, "db/liquibase/outbox-changelog-master.xml")
                            .execute());
        }
    }

    private static Connection connect() throws SQLException {
        return DriverManager.getConnection(mysql.getJdbcUrl(), mysql.getUsername(), mysql.getPassword());
    }

    private static void execute(String sql) throws SQLException {
        try (Connection connection = connect(); Statement stmt = connection.createStatement()) {
            stmt.execute(sql);
        }
    }

    // Each row as "col1 | col2 | ...", so whole schemas compare (and print) as plain lists.
    private static List<String> query(String sql) throws SQLException {
        List<String> rows = new ArrayList<>();
        try (Connection connection = connect(); Statement stmt = connection.createStatement();
             ResultSet rs = stmt.executeQuery(sql)) {
            int columns = rs.getMetaData().getColumnCount();
            while (rs.next()) {
                List<String> values = new ArrayList<>();
                for (int i = 1; i <= columns; i++) {
                    values.add(String.valueOf(rs.getString(i)));
                }
                rows.add(String.join(" | ", values));
            }
        }
        return rows;
    }
}
