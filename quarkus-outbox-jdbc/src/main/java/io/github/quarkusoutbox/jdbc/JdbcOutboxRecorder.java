package io.github.quarkusoutbox.jdbc;

import io.github.quarkusoutbox.core.config.OutboxConfig;
import io.quarkus.arc.runtime.BeanContainer;
import io.quarkus.runtime.annotations.Recorder;
import lombok.extern.slf4j.Slf4j;

/**
 * Creates the outbox table at RUNTIME_INIT, before {@code StartupEvent} is fired.
 * <p>
 * The old approach ({@code @Observes StartupEvent} on a plain CDI bean) raced against
 * Quarkus Scheduler, which starts firing {@code @Scheduled} jobs from its own
 * {@code @Observes @Priority(Interceptor.Priority.PLATFORM_BEFORE) StartupEvent} listener —
 * the lowest priority available, specifically so jobs start before regular observers. No
 * {@code @Priority} on our side can reliably beat that. Running table creation as a
 * {@code @Record(RUNTIME_INIT)} build step that produces a {@code ServiceStartBuildItem}
 * (see {@code QuarkusJdbcBuildSteps}) instead guarantees it completes before {@code
 * StartupEvent} fires at all, since Quarkus ARC's own lifecycle build step consumes every
 * {@code ServiceStartBuildItem} before recording the event dispatch.
 */
@Slf4j
@Recorder
public class JdbcOutboxRecorder {

    public void createTableIfNeeded(BeanContainer beanContainer) {
        JdbcOutboxRepository repository = beanContainer.beanInstance(JdbcOutboxRepository.class);
        OutboxConfig config = beanContainer.beanInstance(OutboxConfig.class);

        if (config.jdbc().autoCreateTable()) {
            log.info("outbox.jdbc.auto-create-table=true: initializing outbox table...");
            repository.createTableIfNotExists();
        } else {
            log.info("outbox.jdbc.auto-create-table=false: skipping outbox table initialization.");
        }
    }
}
