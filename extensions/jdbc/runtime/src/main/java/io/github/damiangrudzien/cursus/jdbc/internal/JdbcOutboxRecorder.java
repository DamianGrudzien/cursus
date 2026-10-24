package io.github.damiangrudzien.cursus.jdbc.internal;

import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.core.internal.config.OutboxConfigRules;
import io.github.damiangrudzien.cursus.jdbc.JdbcOutboxRepository;
import io.github.damiangrudzien.cursus.jdbc.OutboxJdbcConfig;
import io.quarkus.arc.runtime.BeanContainer;
import io.quarkus.runtime.annotations.Recorder;
import org.jboss.logging.Logger;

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
@Recorder
public class JdbcOutboxRecorder {

    private static final Logger log = Logger.getLogger(JdbcOutboxRecorder.class);

    /**
     * Re-checks the JDBC-specific config rule (lease longer than the publish timeout, see
     * {@link OutboxConfigRules#checkLeaseLongerThanPublishTimeout}) against the real runtime
     * values at {@code RUNTIME_INIT}, before the table is created and before the scheduler starts
     * — the build-time check in {@code QuarkusJdbcBuildSteps} can't see values supplied at
     * deployment.
     *
     * @param beanContainer the running ArC bean container
     */
    public void validateConfig(BeanContainer beanContainer) {
        OutboxConfigRules.checkLeaseLongerThanPublishTimeout("quarkus.cursus.jdbc.lease-duration",
                beanContainer.beanInstance(OutboxJdbcConfig.class).leaseDuration(),
                beanContainer.beanInstance(OutboxConfig.class).publish().timeout());
    }

    /** See {@link JdbcOutboxRepository#warnIfGapLockingIsolation()}. */
    public void checkIsolationLevel(BeanContainer beanContainer) {
        beanContainer.beanInstance(JdbcOutboxRepository.class).warnIfGapLockingIsolation();
    }

    /**
     * Bytecode-recorded at {@code RUNTIME_INIT} to conditionally create the outbox table before
     * the application starts.
     * <p>
     * Looks up the already-initialized {@link JdbcOutboxRepository} and {@link OutboxJdbcConfig}
     * CDI beans from the given {@code beanContainer} rather than receiving them as recorder
     * arguments, since build-time recorded values can't carry live bean references. Delegates
     * to {@link JdbcOutboxRepository#createTableIfNotExists()} only when
     * {@code quarkus.cursus.jdbc.auto-create-table=true}; otherwise this is a no-op and schema
     * management is left to the consumer (e.g. the bundled Flyway/Liquibase migrations).
     *
     * @param beanContainer the running ArC bean container, supplied by the
     *                      {@code @Record(RUNTIME_INIT)} build step at application startup
     */
    public void createTableIfNeeded(BeanContainer beanContainer) {
        JdbcOutboxRepository repository = beanContainer.beanInstance(JdbcOutboxRepository.class);
        OutboxJdbcConfig config = beanContainer.beanInstance(OutboxJdbcConfig.class);

        if (config.autoCreateTable()) {
            log.info("quarkus.cursus.jdbc.auto-create-table=true: initializing outbox table...");
            repository.createTableIfNotExists();
        } else {
            log.info("quarkus.cursus.jdbc.auto-create-table=false: skipping outbox table initialization.");
        }
    }
}
