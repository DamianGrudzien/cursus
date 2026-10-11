package io.github.damiangrudzien.outbox.mongodb;

import io.github.damiangrudzien.outbox.core.config.OutboxConfig;
import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import lombok.extern.slf4j.Slf4j;

/**
 * Test-only stand-in for what real consumers get from {@code MongoOutboxRecorder} at
 * {@code RUNTIME_INIT} — same reasoning as JDBC's {@code TestOutboxTableInitializer}: a
 * {@code @QuarkusTest} run directly inside this module never loads
 * {@code quarkus-outbox-mongodb-deployment}, so the recorder-based collection creation never
 * runs here. Deliberately kept out of {@code src/main/java} so it never ships to real consumers.
 */
@Slf4j
@ApplicationScoped
public class TestOutboxCollectionInitializer {

    private final boolean autoCreateCollection;
    private final MongoOutboxRepository repository;

    @Inject
    public TestOutboxCollectionInitializer(MongoOutboxRepository repository, OutboxConfig config) {
        this.repository = repository;
        this.autoCreateCollection = config.mongodb().autoCreateCollection();
    }

    void onStart(@Observes StartupEvent event) {
        if (autoCreateCollection) {
            log.info("outbox.mongodb.auto-create-collection=true: initializing outbox collection (test-only)...");
            repository.createCollectionIfNotExists();
        }
    }
}
