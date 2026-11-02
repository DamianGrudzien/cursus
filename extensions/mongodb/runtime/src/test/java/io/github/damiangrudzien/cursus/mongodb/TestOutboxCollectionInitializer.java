package io.github.damiangrudzien.cursus.mongodb;

import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

/**
 * Creates the collections for this module's own {@code @QuarkusTest}s, which never load
 * {@code cursus-mongodb-deployment}: see JDBC's {@code TestOutboxTableInitializer}.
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
            log.info("quarkus.cursus.mongodb.auto-create-collection=true: initializing outbox collection (test-only)...");
            repository.createCollectionIfNotExists();
        }
    }
}
