package io.github.damiangrudzien.cursus.jdbc.internal;

import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.core.internal.config.OutboxConfigRules;
import io.github.damiangrudzien.cursus.jdbc.OutboxJdbcConfig;
import io.quarkus.agroal.runtime.AgroalDataSourceUtil;
import io.quarkus.arc.runtime.BeanContainer;
import io.quarkus.runtime.annotations.Recorder;
import org.jboss.logging.Logger;

/**
 * Creates the outbox table at {@code RUNTIME_INIT}. An {@code @Observes StartupEvent} bean can't do
 * this: the scheduler starts firing from its own, earliest-priority observer of that event. Quarkus
 * dispatches {@code StartupEvent} only after every {@code ServiceStartBuildItem}, which guarantees
 * that the table exists first.
 */
@Recorder
public class JdbcOutboxRecorder {

    private static final Logger log = Logger.getLogger(JdbcOutboxRecorder.class);

    /**
     * Repeats the build-time lease rule against the real values, before the scheduler starts.
     */
    public void validateConfig(BeanContainer beanContainer) {
        OutboxConfigRules.checkLeaseLongerThanPublishTimeout("quarkus.cursus.jdbc.lease-duration",
                beanContainer.beanInstance(OutboxJdbcConfig.class).leaseDuration(),
                beanContainer.beanInstance(OutboxConfig.class).publish().timeout());
    }

    /** See {@link JdbcOutboxSchema#warnAboutDatasource(String)}. */
    public void checkDatasource(String datasourceName) {
        new JdbcOutboxSchema(AgroalDataSourceUtil.dataSourceInstance(datasourceName).get())
                .warnAboutDatasource(datasourceName);
    }

    public void createTableIfNeeded(BeanContainer beanContainer, String datasourceName) {
        OutboxJdbcConfig config = beanContainer.beanInstance(OutboxJdbcConfig.class);

        if (config.autoCreateTable()) {
            log.info("quarkus.cursus.jdbc.auto-create-table=true: initializing outbox table...");
            new JdbcOutboxSchema(AgroalDataSourceUtil.dataSourceInstance(datasourceName).get()).createIfMissing();
        } else {
            log.info("quarkus.cursus.jdbc.auto-create-table=false: skipping outbox table initialization.");
        }
    }
}
