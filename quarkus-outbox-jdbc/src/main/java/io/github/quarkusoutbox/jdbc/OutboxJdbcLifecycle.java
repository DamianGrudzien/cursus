package io.github.quarkusoutbox.jdbc;

import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import lombok.extern.slf4j.Slf4j;
import org.eclipse.microprofile.config.inject.ConfigProperty;

/**
 * Observes Quarkus startup and optionally auto-creates the outbox table.
 * <p>
 * Controlled by {@code outbox.jdbc.auto-create-table} (default: {@code true}).
 * <p>
 * Disable this if you manage your schema via Flyway or Liquibase:
 * <pre>
 * outbox.jdbc.auto-create-table=false
 * </pre>
 */
@Slf4j
@ApplicationScoped
public class OutboxJdbcLifecycle {

    @ConfigProperty(name = "outbox.jdbc.auto-create-table", defaultValue = "true")
    boolean autoCreateTable;

    private final JdbcOutboxRepository repository;

    @Inject
    public OutboxJdbcLifecycle(JdbcOutboxRepository repository) {
        this.repository = repository;
    }

    void onStart(@Observes StartupEvent event) {
        if (autoCreateTable) {
            log.info("outbox.jdbc.auto-create-table=true: initializing outbox table...");
            repository.createTableIfNotExists();
        } else {
            log.info("outbox.jdbc.auto-create-table=false: skipping outbox table initialization.");
        }
    }
}
