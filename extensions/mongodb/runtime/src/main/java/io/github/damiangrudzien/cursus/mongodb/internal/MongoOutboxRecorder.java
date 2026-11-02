package io.github.damiangrudzien.cursus.mongodb.internal;

import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.core.internal.config.OutboxConfigRules;
import io.github.damiangrudzien.cursus.mongodb.MongoOutboxRepository;
import io.github.damiangrudzien.cursus.mongodb.OutboxMongodbConfig;
import io.quarkus.arc.runtime.BeanContainer;
import io.quarkus.runtime.annotations.Recorder;
import org.jboss.logging.Logger;

/**
 * Creates the outbox collection at {@code RUNTIME_INIT}, before the scheduler starts: see
 * {@code JdbcOutboxRecorder}.
 */
@Recorder
public class MongoOutboxRecorder {

    private static final Logger log = Logger.getLogger(MongoOutboxRecorder.class);

    /**
     * Repeats the build-time lease rule against the real values, before the scheduler starts.
     */
    public void validateConfig(BeanContainer beanContainer) {
        OutboxConfigRules.checkLeaseLongerThanPublishTimeout("quarkus.cursus.mongodb.lease-duration",
                beanContainer.beanInstance(OutboxMongodbConfig.class).leaseDuration(),
                beanContainer.beanInstance(OutboxConfig.class).publish().timeout());
    }

    public void createCollectionIfNeeded(BeanContainer beanContainer) {
        MongoOutboxRepository repository = beanContainer.beanInstance(MongoOutboxRepository.class);
        OutboxMongodbConfig config = beanContainer.beanInstance(OutboxMongodbConfig.class);

        if (config.autoCreateCollection()) {
            log.info("quarkus.cursus.mongodb.auto-create-collection=true: initializing outbox collection...");
            repository.createCollectionIfNotExists();
        } else {
            log.info("quarkus.cursus.mongodb.auto-create-collection=false: skipping outbox collection initialization.");
        }
    }
}
