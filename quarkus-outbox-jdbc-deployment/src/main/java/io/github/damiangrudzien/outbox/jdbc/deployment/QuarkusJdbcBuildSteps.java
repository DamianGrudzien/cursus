package io.github.damiangrudzien.outbox.jdbc.deployment;

import io.github.damiangrudzien.outbox.jdbc.JdbcOutboxRecorder;
import io.github.damiangrudzien.outbox.jdbc.JdbcOutboxRepository;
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

/**
 * Build-time steps for the {@code quarkus-outbox-jdbc} extension: registering the
 * {@link FeatureBuildItem}, exposing {@code JdbcOutboxRepository} to ArC, guaranteeing table
 * creation completes before {@code StartupEvent} fires, and validating JDBC-specific
 * {@code OutboxConfig} (including the build-time {@code outbox.repository.type} storage
 * selector) at build time.
 */
public class QuarkusJdbcBuildSteps {

    /**
     * Registers this extension under the feature name {@code "dgq-jdbc-outbox"} — see
     * {@code QuarkusCoreBuildSteps.buildSteps()} for why every extension deployment module
     * needs to produce one of these.
     */
    @BuildStep
    public FeatureBuildItem buildSteps() {
        return new FeatureBuildItem("dgq-jdbc-outbox");
    }

    /**
     * Registers {@code JdbcOutboxRepository} as a CDI bean via {@link AdditionalBeanBuildItem},
     * for the same reason as {@code quarkus-outbox-core}'s beans: this module also ships without
     * its own Jandex index, so ArC needs to be told about the class explicitly instead of
     * discovering it by scanning. This does not override the class's own
     * {@code @IfBuildProperty(name = "outbox.repository.type", ...)} guard — that conditional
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
        recorder.createTableIfNeeded(beanContainer.getValue());
        return new ServiceStartBuildItem("outbox-jdbc-table-init");
    }

    /**
     * JDBC-specific {@code OutboxConfig} sanity checks — see
     * {@code QuarkusCoreBuildSteps.validateOutboxConfig} for the storage-agnostic ones. Read via
     * plain MicroProfile Config rather than injecting {@code OutboxConfig} directly, since it's
     * a runtime-phase mapping; this is a best-effort check against whatever config sources are
     * visible at build time.
     * <p>
     * This is also where the {@code outbox.repository.type} build-time storage selector is
     * enforced — today only {@code "jdbc"} (or the property being unset) is accepted. Since
     * storage modules deliberately don't depend on each other, a second storage module would
     * need to add its own equivalent check rather than extending this one.
     */
    @BuildStep
    @Produce(ServiceStartBuildItem.class)
    public void validateJdbcConfig() {
        Config config = ConfigProvider.getConfig();

        String repositoryType = config.getOptionalValue("outbox.repository.type", String.class).orElse("jdbc");
        if (!"jdbc".equals(repositoryType)) {
            throw new IllegalStateException(
                    "outbox.repository.type=" + repositoryType + ", but quarkus-outbox-jdbc-deployment only "
                            + "recognizes 'jdbc'. Either remove the property (jdbc is the default), set it "
                            + "to 'jdbc', or add the storage module that implements '" + repositoryType + "'.");
        }

        long leaseDurationSeconds = config.getOptionalValue("outbox.jdbc.lease-duration-seconds", Long.class)
                .orElse(30L);
        long publishTimeoutSeconds = config.getOptionalValue("outbox.publish.timeout-seconds", Long.class)
                .orElse(10L);

        // A claimed row is committed PROCESSING for as long as this cycle's publish/await phase
        // legitimately runs, which is bounded by outbox.publish.timeout-seconds (see
        // OutboxProcessor's batch deadline). The lease must comfortably outlive that, otherwise
        // stale-lock recovery on another instance could reclaim (and re-publish) an event while
        // the instance that actually claimed it is still within its normal publish timeout —
        // causing a duplicate delivery, not just a delay.
        if (leaseDurationSeconds <= publishTimeoutSeconds) {
            throw new IllegalStateException(
                    "outbox.jdbc.lease-duration-seconds (" + leaseDurationSeconds + "s) must be greater than "
                            + "outbox.publish.timeout-seconds (" + publishTimeoutSeconds + "s) — otherwise "
                            + "stale-lock recovery could reclaim an event's lease while another instance is "
                            + "still within its normal publish timeout for it, causing a duplicate delivery.");
        }
    }
}
