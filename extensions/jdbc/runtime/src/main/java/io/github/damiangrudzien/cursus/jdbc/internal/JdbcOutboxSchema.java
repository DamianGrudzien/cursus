package io.github.damiangrudzien.cursus.jdbc.internal;

import io.github.damiangrudzien.cursus.core.spi.OutboxPersistenceException;
import io.quarkus.datasource.common.runtime.DataSourceUtil;
import org.jboss.logging.Logger;

import javax.sql.DataSource;
import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Auto-create of the outbox table, and the startup checks of its datasource.
 * <p>
 * On PostgreSQL and MySQL/MariaDB, auto-create runs the bundled migration scripts, so that it
 * produces exactly the schema Flyway and Liquibase do. A missing table gets every statement; an
 * existing one only the indexes it lacks, and is never altered.
 */
public final class JdbcOutboxSchema {

    private static final Logger log = Logger.getLogger(JdbcOutboxSchema.class);

    // In version order. A new migration goes at the end of both lists.
    static final List<String> POSTGRESQL_SCRIPTS = List.of("db/flyway/postgresql/V1__create_outbox_events.sql");
    static final List<String> MYSQL_SCRIPTS = List.of("db/flyway/mysql/V1__create_outbox_events.sql");

    private static final Pattern CREATE_INDEX =
            Pattern.compile("(?is)^CREATE\\s+INDEX\\s+(?:IF\\s+NOT\\s+EXISTS\\s+)?(\\w+)\\b.*");

    private final DataSource dataSource;

    public JdbcOutboxSchema(DataSource dataSource) {
        this.dataSource = dataSource;
    }

    /** Every resource a script-based auto-create reads, for the native image. */
    public static List<String> scriptResources() {
        List<String> scripts = new ArrayList<>(POSTGRESQL_SCRIPTS);
        scripts.addAll(MYSQL_SCRIPTS);
        return scripts;
    }

    /**
     * Creates the table if it is missing, and any of its indexes that are missing. A failure to
     * create an index is only logged, as instances can race on it at first startup.
     *
     * @throws OutboxPersistenceException if the table could not be created
     */
    public void createIfMissing() {
        try (Connection conn = dataSource.getConnection()) {
            createIfMissing(conn);
        } catch (SQLException e) {
            throw new OutboxPersistenceException("Failed to create the outbox table", e);
        }
    }

    /**
     * {@link #createIfMissing()} on a given connection, outside Quarkus.
     */
    public static void createIfMissing(Connection conn) throws SQLException {
        JdbcDialect dialect = JdbcDialect.of(conn);
        boolean tableExists = tableExists(conn, dialect);
        for (String statement : statements(dialect)) {
            Matcher index = CREATE_INDEX.matcher(statement);
            if (index.matches()) {
                createIndexIfMissing(conn, dialect, index.group(1), statement);
            } else if (!tableExists) {
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute(statement);
                }
            }
        }
        log.infof("Outbox table outbox_events %s.", tableExists ? "already exists" : "created");
    }

    /**
     * Warns about a datasource the claims don't work well on: a database other than PostgreSQL,
     * MySQL or MariaDB, or MySQL/MariaDB at {@code REPEATABLE READ} or {@code SERIALIZABLE}, where
     * the claims' locking reads take gap locks that deadlock with concurrent outbox inserts and so
     * fail business transactions.
     *
     * @param datasourceName the datasource's name, for the property the warning names
     */
    public void warnAboutDatasource(String datasourceName) {
        try (Connection conn = dataSource.getConnection()) {
            JdbcDialect dialect = JdbcDialect.of(conn);
            String product = conn.getMetaData().getDatabaseProductName();
            if (dialect == JdbcDialect.OTHER) {
                log.warnf("The outbox datasource is %s: Cursus supports PostgreSQL, MySQL and MariaDB, and "
                        + "its claims need SELECT ... FOR UPDATE SKIP LOCKED with LIMIT.", product);
                return;
            }
            if (dialect != JdbcDialect.MYSQL) return;
            int isolation = conn.getTransactionIsolation();
            if (isolation == Connection.TRANSACTION_REPEATABLE_READ
                    || isolation == Connection.TRANSACTION_SERIALIZABLE) {
                log.warnf("The outbox datasource runs at %s on %s: the outbox claims' locking reads take gap "
                                + "locks there, which deadlock with concurrent outbox inserts (your business "
                                + "transactions fail with \"Deadlock found\"). Set %s=read-committed.",
                        isolation == Connection.TRANSACTION_SERIALIZABLE ? "SERIALIZABLE" : "REPEATABLE READ",
                        product,
                        DataSourceUtil.dataSourcePropertyKey(datasourceName, "jdbc.transaction-isolation-level"));
            }
        } catch (SQLException e) {
            log.debugf(e, "Could not check the outbox datasource");
        }
    }

    private static List<String> statements(JdbcDialect dialect) {
        return switch (dialect) {
            case POSTGRESQL -> scriptStatements(POSTGRESQL_SCRIPTS);
            case MYSQL -> scriptStatements(MYSQL_SCRIPTS);
            case OTHER -> OTHER_STATEMENTS;
        };
    }

    private static List<String> scriptStatements(List<String> scripts) {
        List<String> statements = new ArrayList<>();
        for (String script : scripts) {
            statements.addAll(split(read(script)));
        }
        return statements;
    }

    private static String read(String resource) {
        try (InputStream in = JdbcOutboxSchema.class.getClassLoader().getResourceAsStream(resource)) {
            if (in == null) {
                throw new IllegalStateException("Missing outbox schema script " + resource);
            }
            return new String(in.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new IllegalStateException("Cannot read outbox schema script " + resource, e);
        }
    }

    // The statements of a script, without "--" comments: split at the semicolons outside string
    // literals, which is all the bundled scripts need.
    static List<String> split(String script) {
        List<String> statements = new ArrayList<>();
        StringBuilder current = new StringBuilder();
        boolean inString = false;
        for (int i = 0; i < script.length(); i++) {
            char c = script.charAt(i);
            if (!inString && c == '-' && i + 1 < script.length() && script.charAt(i + 1) == '-') {
                while (i < script.length() && script.charAt(i) != '\n') i++;
                current.append('\n');
            } else if (!inString && c == ';') {
                addStatement(statements, current);
            } else {
                if (c == '\'') inString = !inString;
                current.append(c);
            }
        }
        addStatement(statements, current);
        return statements;
    }

    private static void addStatement(List<String> statements, StringBuilder current) {
        String statement = current.toString().strip();
        if (!statement.isEmpty()) {
            statements.add(statement);
        }
        current.setLength(0);
    }

    // In the schema unqualified statements write to: another schema's outbox_events table must
    // not answer for this one.
    private static boolean tableExists(Connection conn, JdbcDialect dialect) throws SQLException {
        String schema = dialect == JdbcDialect.POSTGRESQL ? conn.getSchema() : null;
        for (String name : List.of("outbox_events", "OUTBOX_EVENTS")) {
            try (ResultSet rs = conn.getMetaData().getTables(conn.getCatalog(), schema, name, new String[]{"TABLE"})) {
                if (rs.next()) return true;
            }
        }
        return false;
    }

    // Through the metadata, as MySQL has no CREATE INDEX IF NOT EXISTS.
    private static void createIndexIfMissing(Connection conn, JdbcDialect dialect, String indexName,
                                             String createIndexSql) throws SQLException {
        String schema = dialect == JdbcDialect.POSTGRESQL ? conn.getSchema() : null;
        String table = dialect == JdbcDialect.OTHER && conn.getMetaData().storesUpperCaseIdentifiers()
                ? "OUTBOX_EVENTS" : "outbox_events";
        try (ResultSet rs = conn.getMetaData().getIndexInfo(conn.getCatalog(), schema, table, false, false)) {
            while (rs.next()) {
                if (indexName.equalsIgnoreCase(rs.getString("INDEX_NAME"))) {
                    return;
                }
            }
        }
        try (Statement stmt = conn.createStatement()) {
            stmt.execute(createIndexSql);
        } catch (SQLException ex) {
            log.warnf("Failed to create index %s on outbox_events (it may come from a concurrent startup): %s",
                    indexName, ex.getMessage());
        }
    }

    // Any other database: the columns of the scripts in standard SQL, and their indexes leading
    // with status, like MySQL's. TIMESTAMP(3), as the scripts' timestamps keep milliseconds.
    private static final List<String> OTHER_STATEMENTS = List.of("""
            CREATE TABLE IF NOT EXISTS outbox_events (
                id             VARCHAR(36)   NOT NULL,
                event_type     VARCHAR(255)  NOT NULL,
                aggregate_type VARCHAR(255)  NOT NULL,
                aggregate_id   VARCHAR(255)  NOT NULL,
                payload        TEXT          NOT NULL,
                headers        TEXT,
                status         VARCHAR(20)   NOT NULL DEFAULT 'PENDING',
                retry_count    INT           NOT NULL DEFAULT 0,
                last_error     TEXT,
                created_at     TIMESTAMP(3)  NOT NULL,
                published_at   TIMESTAMP(3),
                locked_until   TIMESTAMP(3),
                locked_by      VARCHAR(255),
                next_retry_at  TIMESTAMP(3),
                seq            BIGINT        GENERATED BY DEFAULT AS IDENTITY NOT NULL,
                CONSTRAINT pk_outbox_events PRIMARY KEY (id),
                CONSTRAINT uk_outbox_events_seq UNIQUE (seq)
            )""",
            "CREATE INDEX idx_outbox_status_created ON outbox_events (status, created_at)",
            "CREATE INDEX idx_outbox_aggregate_seq ON outbox_events (aggregate_id, status, seq)",
            "CREATE INDEX idx_outbox_status_locked_until ON outbox_events (status, locked_until)",
            "CREATE INDEX idx_outbox_status_next_retry_at ON outbox_events (status, next_retry_at)",
            "CREATE INDEX idx_outbox_published_at ON outbox_events (status, published_at)");
}
