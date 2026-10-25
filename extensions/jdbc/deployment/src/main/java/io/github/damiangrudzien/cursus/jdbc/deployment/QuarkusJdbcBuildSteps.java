package io.github.damiangrudzien.cursus.jdbc.deployment;

import io.github.damiangrudzien.cursus.core.config.OutboxBuildTimeConfig;
import io.github.damiangrudzien.cursus.core.deployment.OutboxStorageBuildItem;
import io.github.damiangrudzien.cursus.core.internal.config.OutboxConfigRules;
import io.github.damiangrudzien.cursus.jdbc.JdbcOutboxRepository;
import io.github.damiangrudzien.cursus.jdbc.OutboxJdbcBuildTimeConfig;
import io.github.damiangrudzien.cursus.jdbc.internal.JdbcOutboxRecorder;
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
import io.quarkus.runtime.configuration.ConfigurationException;
import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.config.ConfigProvider;

import java.time.Duration;
import java.util.List;

/**
 * Build-time steps for the {@code cursus-jdbc} extension: registering the
 * {@link FeatureBuildItem}, announcing {@code "jdbc"} as a recognized {@code
 * quarkus.cursus.repository.type} value (see {@link OutboxStorageBuildItem}), exposing
 * {@code JdbcOutboxRepository} to ArC, guaranteeing table creation completes before
 * {@code StartupEvent} fires, and validating JDBC-specific config at build time. The Dev UI card
 * is storage-agnostic and lives in {@code cursus-core-deployment}.
 */
public class QuarkusJdbcBuildSteps {

    /**
     * Registers this extension under the feature name {@code "cursus-jdbc"} — see
     * {@code QuarkusCoreBuildSteps.feature()} for why every extension deployment module
     * needs to produce one of these.
     */
    @BuildStep
    public FeatureBuildItem feature() {
        return new FeatureBuildItem("cursus-jdbc");
    }

    /**
     * Announces {@code "jdbc"} as a recognized {@code quarkus.cursus.repository.type} value — see
     * {@code QuarkusCoreBuildSteps.validateRepositoryType}, which collects one of these from
     * every storage module on the classpath instead of each one hardcoding its own check
     * against a literal name.
     */
    @BuildStep
    public OutboxStorageBuildItem announceStorageType() {
        return new OutboxStorageBuildItem("jdbc");
    }

    /**
     * Registers {@code JdbcOutboxRepository} as a CDI bean via {@link AdditionalBeanBuildItem},
     * for the same reason as {@code cursus-core}'s beans: this module also ships without
     * its own Jandex index, so ArC needs to be told about the class explicitly instead of
     * discovering it by scanning. Only when JDBC is the selected storage
     * ({@code quarkus.cursus.repository.type}, default {@code jdbc}): the class's own
     * {@code @IfBuildProperty} doesn't gate a bean registered this way (it is evaluated against the
     * bean archive index, which a jar without a Jandex index isn't part of), so with another storage
     * module on the classpath both repositories would be beans. Must run before {@link
     * #initOutboxTable} can resolve the bean, which it does implicitly by consuming a
     * {@link BeanContainerBuildItem} that Quarkus's ArC processing only produces once all
     * {@link AdditionalBeanBuildItem}s have been folded into the bean container.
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
     * Fails the build when {@code quarkus.cursus.jdbc.datasource} names a datasource that isn't
     * configured (or, unset, when there is no default datasource) — instead of the first claim
     * failing at runtime.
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
     * Creates the outbox table before {@code StartupEvent} fires, so it can never race
     * against Quarkus Scheduler's first {@code @Scheduled} tick — see the Javadoc on
     * {@link JdbcOutboxRecorder} for why a plain {@code @Observes StartupEvent} bean
     * ({@code OutboxJdbcLifecycle}, now removed) could not guarantee this. Producing
     * {@link ServiceStartBuildItem} is what makes ARC's lifecycle build step wait for this
     * recorder before it dispatches {@code StartupEvent} at all.
     */
    @BuildStep
    @Record(ExecutionTime.RUNTIME_INIT)
    public ServiceStartBuildItem initOutboxTable(JdbcOutboxRecorder recorder, BeanContainerBuildItem beanContainer,
                                                 OutboxBuildTimeConfig buildTimeConfig) {
        if (!selected(buildTimeConfig)) {
            return null; // no JdbcOutboxRepository bean, see beans()
        }
        recorder.validateConfig(beanContainer.getValue());
        recorder.checkIsolationLevel(beanContainer.getValue());
        recorder.createTableIfNeeded(beanContainer.getValue());
        return new ServiceStartBuildItem("outbox-jdbc-table-init");
    }

    /**
     * JDBC-specific {@code OutboxConfig} sanity checks — see
     * {@code QuarkusCoreBuildSteps.validateOutboxConfig} for the storage-agnostic ones and
     * {@code validateRepositoryType} for the {@code quarkus.cursus.repository.type} selector itself.
     * Read via plain MicroProfile Config rather than injecting {@code OutboxConfig} directly,
     * since it's a runtime-phase mapping; this is a best-effort check against whatever config
     * sources are visible at build time.
     */
    @BuildStep
    @Produce(ServiceStartBuildItem.class)
    public void validateJdbcConfig(OutboxBuildTimeConfig buildTimeConfig) {
        if (!selected(buildTimeConfig)) {
            return; // another storage is selected: its own lease rule applies, not this one
        }
        Config config = ConfigProvider.getConfig();

        Duration leaseDuration = config.getOptionalValue("quarkus.cursus.jdbc.lease-duration", Duration.class)
                .orElse(Duration.ofSeconds(30));
        Duration publishTimeout = config.getOptionalValue("quarkus.cursus.publish.timeout", Duration.class)
                .orElse(Duration.ofSeconds(10));

        OutboxConfigRules.checkLeaseLongerThanPublishTimeout("quarkus.cursus.jdbc.lease-duration",
                leaseDuration, publishTimeout);
    }
}
