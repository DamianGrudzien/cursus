package io.github.damiangrudzien.outbox.mongodb;

import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

/**
 * Test-only stand-in for what real consumers get from {@code MongoOutboxRecorder} at
 * {@code RUNTIME_INIT} — same reasoning as JDBC's {@code TestOutboxTableInitializer}: a
 * {@code @QuarkusTest} run directly inside this module never loads
 * {@code quarkus-outbox-mongodb-deployment}, so the recorder-based collection creation never
 * runs here. Deliberately kept out of {@code src/main/java} so it never ships to real consumers.
 */
@ApplicationScoped
public class TestOutboxCollectionInitializer {

    private static final Logger log = Logger.getLogger(TestOutboxCollectionInitializer.class);

    private final boolean autoCreateCollection;
    private final MongoOutboxRepository repository;

    @Inject
    public TestOutboxCollectionInitializer(MongoOutboxRepository repository, OutboxMongodbConfig config) {
        this.repository = repository;
        this.autoCreateCollection = config.autoCreateCollection();
    }

    void onStart(@Observes StartupEvent event) {
        if (autoCreateCollection) {
            log.info("quarkus.outbox.mongodb.auto-create-collection=true: initializing outbox collection (test-only)...");
            repository.createCollectionIfNotExists();
        }
    }
}
