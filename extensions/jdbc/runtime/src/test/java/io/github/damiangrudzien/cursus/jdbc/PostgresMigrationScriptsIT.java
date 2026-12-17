package io.github.damiangrudzien.cursus.jdbc;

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
import org.testcontainers.postgresql.PostgreSQLContainer;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;

/**
 * The library's PostgreSQL schema three ways against a real PostgreSQL: the Flyway script
 * ({@code db/flyway/postgresql}), the Liquibase changelog and auto-create must each produce the
 * same, complete schema. Plain JUnit, no Quarkus: all three only need a JDBC connection.
 */
class PostgresMigrationScriptsIT {

    private static final String SCHEMA_COLUMNS_SQL = "SELECT column_name, data_type, is_nullable, is_identity, "
            + "column_default FROM information_schema.columns WHERE table_name = 'outbox_events' ORDER BY column_name";
    private static final String SCHEMA_INDEXES_SQL = "SELECT indexname, indexdef FROM pg_indexes "
            + "WHERE tablename = 'outbox_events' ORDER BY indexname";
    private static final String SCHEMA_CONSTRAINTS_SQL = "SELECT conname, pg_get_constraintdef(oid) FROM pg_constraint "
            + "WHERE conrelid = 'outbox_events'::regclass ORDER BY conname";

    private static PostgreSQLContainer postgres;

    @BeforeAll
    static void start() {
        postgres = new PostgreSQLContainer("postgres:16-alpine");
        postgres.start();
    }

    @AfterAll
    static void stop() {
        if (postgres != null) {
            postgres.stop();
        }
    }

    @Test
    void flywayLiquibaseAndAutoCreateProduceTheSameCompleteSchema() throws Exception {
        Flyway.configure()
                .dataSource(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword())
                .locations("classpath:db/flyway/postgresql")
                .load()
                .migrate();
        List<String> flywayColumns = query(SCHEMA_COLUMNS_SQL);
        List<String> flywayIndexes = query(SCHEMA_INDEXES_SQL);
        List<String> flywayConstraints = query(SCHEMA_CONSTRAINTS_SQL);
        assertCompleteSchema(flywayColumns, flywayIndexes, flywayConstraints);
        assertSeqFollowsInsertionOrder();

        execute("DROP TABLE outbox_events");
        execute("DROP TABLE flyway_schema_history");
        liquibaseUpdate();

        Assertions.assertEquals(flywayColumns, query(SCHEMA_COLUMNS_SQL), "columns differ between Flyway and Liquibase");
        Assertions.assertEquals(flywayIndexes, query(SCHEMA_INDEXES_SQL), "indexes differ between Flyway and Liquibase");
        Assertions.assertEquals(flywayConstraints, query(SCHEMA_CONSTRAINTS_SQL),
                "constraints differ between Flyway and Liquibase");

        execute("DROP TABLE outbox_events");
        autoCreate();
        Assertions.assertEquals(flywayColumns, query(SCHEMA_COLUMNS_SQL), "columns differ between Flyway and auto-create");
        Assertions.assertEquals(flywayIndexes, query(SCHEMA_INDEXES_SQL), "indexes differ between Flyway and auto-create");
        Assertions.assertEquals(flywayConstraints, query(SCHEMA_CONSTRAINTS_SQL),
                "constraints differ between Flyway and auto-create");

        // Over an existing table: a no-op, apart from recreating a missing index.
        execute("DROP INDEX idx_outbox_aggregate_seq");
        autoCreate();
        Assertions.assertEquals(flywayIndexes, query(SCHEMA_INDEXES_SQL), "a missing index was not recreated");
        Assertions.assertEquals(flywayColumns, query(SCHEMA_COLUMNS_SQL));
    }

    private static void autoCreate() throws SQLException {
        try (Connection connection = connect()) {
            JdbcOutboxSchema.createIfMissing(connection);
        }
    }

    private static void assertCompleteSchema(List<String> columns, List<String> indexes, List<String> constraints) {
        String all = String.join("\n", columns);
        for (String column : List.of("created_at", "published_at", "locked_until", "next_retry_at")) {
            Assertions.assertTrue(all.contains(column + " | timestamp with time zone"), column + " is not TIMESTAMPTZ:\n" + all);
        }
        Assertions.assertTrue(all.contains("seq | bigint | NO | YES"), "seq is not a NOT NULL identity column:\n" + all);

        List<String> names = indexes.stream().map(i -> i.substring(0, i.indexOf(" |"))).toList();
        Assertions.assertEquals(List.of("idx_outbox_aggregate_seq", "idx_outbox_failed_next_retry_at",
                "idx_outbox_processing_locked_until", "idx_outbox_published_at", "idx_outbox_status_created",
                "pk_outbox_events", "uk_outbox_events_seq"), names);
        Assertions.assertTrue(constraints.stream().anyMatch(c -> c.startsWith("chk_outbox_status |")), constraints.toString());
    }

    // seq, not created_at, is an aggregate's delivery order: rows inserted with created_at running
    // backwards must still come back in insertion order.
    private static void assertSeqFollowsInsertionOrder() throws SQLException {
        for (Map.Entry<String, String> row : List.of(Map.entry("P-1", "2026-01-01 00:00:03+00"),
                Map.entry("P-2", "2026-01-01 00:00:02+00"), Map.entry("P-3", "2026-01-01 00:00:01+00"))) {
            execute("INSERT INTO outbox_events (id, event_type, aggregate_type, aggregate_id, payload, created_at) "
                    + "VALUES ('" + row.getKey() + "', 'E', 'A', 'agg-1', '{}', '" + row.getValue() + "')");
        }
        Assertions.assertEquals(List.of("P-1", "P-2", "P-3"),
                query("SELECT id FROM outbox_events WHERE aggregate_id = 'agg-1' ORDER BY seq"));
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
        return DriverManager.getConnection(postgres.getJdbcUrl(), postgres.getUsername(), postgres.getPassword());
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
