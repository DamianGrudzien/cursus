package io.github.damiangrudzien.outbox.mongodb;

import io.github.damiangrudzien.outbox.core.config.OutboxConfig;
import io.quarkus.arc.runtime.BeanContainer;
import io.quarkus.runtime.annotations.Recorder;
import lombok.extern.slf4j.Slf4j;

/**
 * Creates the outbox collection at {@code RUNTIME_INIT}, before {@code StartupEvent} is fired —
 * same reasoning and mechanism as {@code JdbcOutboxRecorder} (see its Javadoc): a plain
 * {@code @Observes StartupEvent} bean would race against Quarkus Scheduler's own
 * {@code @Observes @Priority(PLATFORM_BEFORE) StartupEvent} listener.
 */
@Slf4j
@Recorder
public class MongoOutboxRecorder {

    /**
     * Re-checks the lease-vs-publish-timeout rule against the real runtime values at {@code
     * RUNTIME_INIT} — the build-time check in {@code QuarkusMongodbBuildSteps} can't see values
     * supplied at deployment.
     */
    public void validateConfig(BeanContainer beanContainer) {
        OutboxConfig config = beanContainer.beanInstance(OutboxConfig.class);
        long lease = config.mongodb().leaseDurationSeconds();
        long publishTimeout = config.publish().timeoutSeconds();
        if (lease <= publishTimeout) {
            throw new IllegalStateException(
                    "outbox.mongodb.lease-duration-seconds (" + lease + ") must be greater than "
                            + "outbox.publish.timeout-seconds (" + publishTimeout + ").");
        }
    }

    public void createCollectionIfNeeded(BeanContainer beanContainer) {
        MongoOutboxRepository repository = beanContainer.beanInstance(MongoOutboxRepository.class);
        OutboxConfig config = beanContainer.beanInstance(OutboxConfig.class);

        if (config.mongodb().autoCreateCollection()) {
            log.info("outbox.mongodb.auto-create-collection=true: initializing outbox collection...");
            repository.createCollectionIfNotExists();
        } else {
            log.info("outbox.mongodb.auto-create-collection=false: skipping outbox collection initialization.");
        }
    }
}
