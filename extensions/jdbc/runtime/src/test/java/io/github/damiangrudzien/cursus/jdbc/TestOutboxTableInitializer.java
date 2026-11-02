package io.github.damiangrudzien.cursus.jdbc;

import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

/**
 * Creates the table for this module's own {@code @QuarkusTest}s, which never load
 * {@code cursus-jdbc-deployment}, so {@code JdbcOutboxRecorder} doesn't run here. Test scope only:
 * as a plain {@code StartupEvent} observer it could race the scheduler in an application.
 */
@ApplicationScoped
public class TestOutboxTableInitializer {

    private static final Logger log = Logger.getLogger(TestOutboxTableInitializer.class);

    private final boolean autoCreateTable;

    private final JdbcOutboxRepository repository;

    @Inject
    public TestOutboxTableInitializer(JdbcOutboxRepository repository, OutboxJdbcConfig config) {
        this.repository = repository;
        this.autoCreateTable = config.autoCreateTable();
    }

    void onStart(@Observes StartupEvent event) {
        if (autoCreateTable) {
            log.info("quarkus.cursus.jdbc.auto-create-table=true: initializing outbox table (test-only)...");
            repository.createTableIfNotExists();
        }
    }
}
