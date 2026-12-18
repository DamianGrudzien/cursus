package io.github.damiangrudzien.cursus.jdbc.deployment;

import io.github.damiangrudzien.cursus.core.config.OutboxBuildTimeConfig;
import io.github.damiangrudzien.cursus.core.deployment.OutboxStorageBuildItem;
import io.github.damiangrudzien.cursus.core.internal.config.OutboxConfigRules;
import io.github.damiangrudzien.cursus.jdbc.JdbcOutboxRepository;
import io.github.damiangrudzien.cursus.jdbc.OutboxJdbcBuildTimeConfig;
import io.github.damiangrudzien.cursus.jdbc.internal.JdbcOutboxRecorder;
import io.github.damiangrudzien.cursus.jdbc.internal.JdbcOutboxSchema;
import io.quarkus.agroal.spi.JdbcDataSourceBuildItem;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.arc.deployment.BeanContainerBuildItem;
import io.quarkus.datasource.common.runtime.DataSourceUtil;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.annotations.ExecutionTime;
import io.quarkus.deployment.annotations.Produce;
import io.quarkus.deployment.annotations.Record;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.deployment.builditem.ServiceStartBuildItem;
import io.quarkus.deployment.builditem.nativeimage.NativeImageResourceBuildItem;
import io.quarkus.runtime.configuration.ConfigurationException;
import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.config.ConfigProvider;

import java.time.Duration;
import java.util.List;

/**
 * Build steps of {@code cursus-jdbc}.
 */
public class QuarkusJdbcBuildSteps {

    @BuildStep
    public FeatureBuildItem feature() {
        return new FeatureBuildItem("cursus-jdbc");
    }

    @BuildStep
    public OutboxStorageBuildItem announceStorageType() {
        return new OutboxStorageBuildItem("jdbc");
    }

    /**
     * Only when JDBC is selected: the class's {@code @IfBuildProperty} doesn't gate a bean registered
     * this way, so with another storage on the classpath both repositories would be beans.
     */
    @BuildStep
    public void beans(OutboxBuildTimeConfig buildTimeConfig, BuildProducer<AdditionalBeanBuildItem> beans) {
        if (selected(buildTimeConfig)) {
            beans.produce(new AdditionalBeanBuildItem(JdbcOutboxRepository.class));
        }
    }

    private static boolean selected(OutboxBuildTimeConfig buildTimeConfig) {
        return "jdbc".equals(buildTimeConfig.repository().type());
    }

    /**
     * Auto-create reads the bundled migration scripts at runtime.
     */
    @BuildStep
    public NativeImageResourceBuildItem schemaScripts(OutboxBuildTimeConfig buildTimeConfig) {
        return selected(buildTimeConfig) ? new NativeImageResourceBuildItem(JdbcOutboxSchema.scriptResources()) : null;
    }

    /**
     * Fails the build when the datasource isn't configured, instead of the first claim at runtime.
     */
    @BuildStep
    @Produce(ServiceStartBuildItem.class)
    public void validateDatasource(OutboxBuildTimeConfig buildTimeConfig, OutboxJdbcBuildTimeConfig jdbcBuildTimeConfig,
                                   List<JdbcDataSourceBuildItem> dataSources) {
        if (!selected(buildTimeConfig)) {
            return;
        }
        String name = jdbcBuildTimeConfig.datasource().orElse(DataSourceUtil.DEFAULT_DATASOURCE_NAME);
        List<String> available = dataSources.stream().map(JdbcDataSourceBuildItem::getName).toList();
        if (!available.contains(name)) {
            throw new ConfigurationException((DataSourceUtil.isDefault(name)
                    ? "The outbox uses the default datasource, which isn't configured"
                    : "quarkus.cursus.jdbc.datasource=" + name + " names no configured JDBC datasource")
                    + " (configured: " + (available.isEmpty() ? "none" : String.join(", ", available))
                    + "). Configure it, or set quarkus.cursus.jdbc.datasource to the one your business writes use.");
        }
    }

    /**
     * Before {@code StartupEvent}, see {@link JdbcOutboxRecorder}.
     */
    @BuildStep
    @Record(ExecutionTime.RUNTIME_INIT)
    public ServiceStartBuildItem initOutboxTable(JdbcOutboxRecorder recorder, BeanContainerBuildItem beanContainer,
                                                 OutboxBuildTimeConfig buildTimeConfig,
                                                 OutboxJdbcBuildTimeConfig jdbcBuildTimeConfig) {
        if (!selected(buildTimeConfig)) {
            return null; // no JdbcOutboxRepository bean, see beans()
        }
        String datasourceName = jdbcBuildTimeConfig.datasource().orElse(DataSourceUtil.DEFAULT_DATASOURCE_NAME);
        recorder.validateConfig(beanContainer.getValue());
        recorder.checkDatasource(datasourceName);
        recorder.createTableIfNeeded(beanContainer.getValue(), datasourceName);
        return new ServiceStartBuildItem("outbox-jdbc-table-init");
    }

    /**
     * Checks the lease against the config sources visible at build time, through plain MicroProfile
     * Config: {@code OutboxConfig} is a runtime mapping.
     */
    @BuildStep
    @Produce(ServiceStartBuildItem.class)
    public void validateJdbcConfig(OutboxBuildTimeConfig buildTimeConfig) {
        if (!selected(buildTimeConfig)) {
            return; // another storage is selected: its own lease rule applies, not this one
        }
        Config config = ConfigProvider.getConfig();

        Duration leaseDuration = config.getOptionalValue("quarkus.cursus.jdbc.lease-duration", Duration.class)
                .orElse(Duration.parse(OutboxConfigRules.DEFAULT_LEASE_DURATION));
        Duration publishTimeout = config.getOptionalValue("quarkus.cursus.publish.timeout", Duration.class)
                .orElse(Duration.parse(OutboxConfigRules.DEFAULT_PUBLISH_TIMEOUT));

        OutboxConfigRules.checkLeaseLongerThanPublishTimeout("quarkus.cursus.jdbc.lease-duration",
                leaseDuration, publishTimeout);
    }
}
