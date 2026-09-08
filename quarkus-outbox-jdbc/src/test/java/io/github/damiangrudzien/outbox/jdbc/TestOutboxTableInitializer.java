package io.github.damiangrudzien.outbox.jdbc;

import io.github.damiangrudzien.outbox.core.config.OutboxConfig;
import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import lombok.extern.slf4j.Slf4j;

/**
 * Test-only stand-in for what real consumers get from {@code JdbcOutboxRecorder} at
 * {@code RUNTIME_INIT} (see {@code quarkus-outbox-jdbc-deployment}).
 * <p>
 * {@code @QuarkusTest} run directly inside this module never loads
 * {@code quarkus-outbox-jdbc-deployment} — Quarkus auto-indexes the tested module's own
 * classes (main *and* test sources) as "the application", bypassing the deployment/extension
 * mechanism entirely. So the recorder-based table creation never runs here, and this plain
 * {@code @Observes StartupEvent} bean fills in — deliberately kept out of {@code
 * src/main/java} so it never ships to real consumers, who don't need it and shouldn't risk
 * it racing against anything (see {@code JdbcOutboxRecorder} for why the equivalent production bean used to race
 * against Quarkus Scheduler's own {@code @Observes @Priority(PLATFORM_BEFORE) StartupEvent}).
 */
@Slf4j
@ApplicationScoped
public class TestOutboxTableInitializer {

    private final boolean autoCreateTable;

    private final JdbcOutboxRepository repository;

    @Inject
    public TestOutboxTableInitializer(JdbcOutboxRepository repository, OutboxConfig config) {
        this.repository = repository;
        this.autoCreateTable = config.jdbc().autoCreateTable();
    }

    void onStart(@Observes StartupEvent event) {
        if (autoCreateTable) {
            log.info("outbox.jdbc.auto-create-table=true: initializing outbox table (test-only)...");
            repository.createTableIfNotExists();
        }
    }
}
