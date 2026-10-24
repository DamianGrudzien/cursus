package io.github.damiangrudzien.cursus.mongodb.internal;

import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.core.internal.config.OutboxConfigRules;
import io.github.damiangrudzien.cursus.mongodb.MongoOutboxRepository;
import io.github.damiangrudzien.cursus.mongodb.OutboxMongodbConfig;
import io.quarkus.arc.runtime.BeanContainer;
import io.quarkus.runtime.annotations.Recorder;
import org.jboss.logging.Logger;

/**
 * Creates the outbox collection at {@code RUNTIME_INIT}, before {@code StartupEvent} is fired —
 * same reasoning and mechanism as {@code JdbcOutboxRecorder} (see its Javadoc): a plain
 * {@code @Observes StartupEvent} bean would race against Quarkus Scheduler's own
 * {@code @Observes @Priority(PLATFORM_BEFORE) StartupEvent} listener.
 */
@Recorder
public class MongoOutboxRecorder {

    private static final Logger log = Logger.getLogger(MongoOutboxRecorder.class);

    /**
     * Re-checks the lease-vs-publish-timeout rule against the real runtime values at {@code
     * RUNTIME_INIT} — the build-time check in {@code QuarkusMongodbBuildSteps} can't see values
     * supplied at deployment.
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
