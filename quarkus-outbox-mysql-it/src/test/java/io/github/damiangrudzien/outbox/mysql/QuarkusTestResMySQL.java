package io.github.damiangrudzien.outbox.mysql;

import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;
import org.testcontainers.containers.JdbcDatabaseContainer;
import org.testcontainers.containers.MariaDBContainer;
import org.testcontainers.containers.MySQLContainer;

import java.util.Map;

/**
 * Starts the database for {@link MySqlJdbcOutboxRepositoryIT}: MySQL 8.4 (LTS) by default, or
 * MariaDB 11.4 (LTS) when the system property {@code outbox-it.database=mariadb} is set — which
 * is how {@code quarkus-outbox-mariadb-it} runs these same test sources against MariaDB with the
 * MariaDB JDBC driver. Plain Testcontainers instead of Quarkus Dev Services, so the image versions
 * are pinned here, next to the tests that depend on their behaviour.
 */
public class QuarkusTestResMySQL implements QuarkusTestResourceLifecycleManager {

    private JdbcDatabaseContainer<?> database;

    static boolean mariaDb() {
        return "mariadb".equals(System.getProperty("outbox-it.database"));
    }

    static JdbcDatabaseContainer<?> newContainer() {
        return mariaDb() ? new MariaDBContainer<>("mariadb:11.4") : new MySQLContainer<>("mysql:8.4");
    }

    @Override
    public Map<String, String> start() {
        database = newContainer();
        database.start();
        return Map.of(
                "quarkus.datasource.jdbc.url", database.getJdbcUrl(),
                "quarkus.datasource.username", database.getUsername(),
                "quarkus.datasource.password", database.getPassword());
    }

    @Override
    public void stop() {
        if (database != null) {
            database.stop();
        }
    }
}
