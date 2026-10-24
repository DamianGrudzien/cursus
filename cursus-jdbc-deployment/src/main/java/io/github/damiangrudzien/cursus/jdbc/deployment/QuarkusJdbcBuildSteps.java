package io.github.damiangrudzien.cursus.jdbc.deployment;

import io.github.damiangrudzien.cursus.core.deployment.OutboxStorageBuildItem;
import io.github.damiangrudzien.cursus.jdbc.internal.JdbcConfigRules;
import io.github.damiangrudzien.cursus.jdbc.internal.JdbcOutboxRecorder;
import io.github.damiangrudzien.cursus.jdbc.JdbcOutboxRepository;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.arc.deployment.BeanContainerBuildItem;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.annotations.ExecutionTime;
import io.quarkus.deployment.annotations.Produce;
import io.quarkus.deployment.annotations.Record;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.deployment.builditem.ServiceStartBuildItem;
import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.config.ConfigProvider;

import java.time.Duration;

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
     * {@code QuarkusCoreBuildSteps.buildSteps()} for why every extension deployment module
     * needs to produce one of these.
     */
    @BuildStep
    public FeatureBuildItem buildSteps() {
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
     * discovering it by scanning. This does not override the class's own
     * {@code @IfBuildProperty(name = "quarkus.cursus.repository.type", ...)} guard — that conditional
     * activation still applies on top of this registration. Must run before {@link
     * #initOutboxTable} can resolve the bean, which it does implicitly by consuming a
     * {@link BeanContainerBuildItem} that Quarkus's ArC processing only produces once all
     * {@link AdditionalBeanBuildItem}s have been folded into the bean container.
     */
    @BuildStep
    public AdditionalBeanBuildItem additionalBuildStep() {
        return new AdditionalBeanBuildItem(JdbcOutboxRepository.class);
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
    public ServiceStartBuildItem initOutboxTable(JdbcOutboxRecorder recorder, BeanContainerBuildItem beanContainer) {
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
    public void validateJdbcConfig() {
        Config config = ConfigProvider.getConfig();

        Duration leaseDuration = config.getOptionalValue("quarkus.cursus.jdbc.lease-duration", Duration.class)
                .orElse(Duration.ofSeconds(30));
        Duration publishTimeout = config.getOptionalValue("quarkus.cursus.publish.timeout", Duration.class)
                .orElse(Duration.ofSeconds(10));

        JdbcConfigRules.checkLeaseLongerThanPublishTimeout(leaseDuration, publishTimeout);
    }
}
