package io.github.damiangrudzien.outbox.mysql;

import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;
import org.testcontainers.containers.MySQLContainer;

import java.util.Map;

/**
 * Starts MySQL 8.4 (LTS) for {@link MySqlJdbcOutboxRepositoryIT}. A plain Testcontainer instead of
 * Quarkus Dev Services, so the image version is pinned here, next to the tests that depend on
 * MySQL-specific behaviour (AUTO_INCREMENT, DATETIME(3), next-key locking under SKIP LOCKED).
 */
public class QuarkusTestResMySQL implements QuarkusTestResourceLifecycleManager {

    private MySQLContainer<?> mysql;

    @Override
    public Map<String, String> start() {
        mysql = new MySQLContainer<>("mysql:8.4");
        mysql.start();
        return Map.of(
                "quarkus.datasource.jdbc.url", mysql.getJdbcUrl(),
                "quarkus.datasource.username", mysql.getUsername(),
                "quarkus.datasource.password", mysql.getPassword());
    }

    @Override
    public void stop() {
        if (mysql != null) {
            mysql.stop();
        }
    }
}
