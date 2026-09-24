package io.github.damiangrudzien.outbox.core.deployment;

import io.github.damiangrudzien.outbox.core.monitoring.OutboxMetrics;
import io.github.damiangrudzien.outbox.core.serialization.OutboxHeadersSerializer;
import io.github.damiangrudzien.outbox.core.service.OutboxDisabledSkipPredicate;
import io.github.damiangrudzien.outbox.core.service.OutboxProcessingTransactions;
import io.github.damiangrudzien.outbox.core.service.OutboxProcessor;
import io.github.damiangrudzien.outbox.core.service.OutboxService;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.annotations.Produce;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.deployment.builditem.IndexDependencyBuildItem;
import io.quarkus.deployment.builditem.ServiceStartBuildItem;
import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.config.ConfigProvider;

import java.time.Duration;
import java.time.format.DateTimeParseException;

/**
 * Build-time steps that turn {@code quarkus-outbox-core} into a proper Quarkus extension:
 * registering the extension's {@link FeatureBuildItem}, exposing its runtime CDI beans to ArC,
 * making the runtime jar visible to sibling extensions' own Jandex-based build-time scans, and
 * running storage-agnostic build-time validation of {@code OutboxConfig}.
 */
public class QuarkusCoreBuildSteps {

    /**
     * Registers this extension under the feature name {@code "dgq-core-outbox"}. This is what
     * makes {@code quarkus-outbox-core} show up in Quarkus's "Installed Features" build report
     * and is what the {@code quarkus-extension-maven-plugin}-generated descriptor expects every
     * augmenting deployment module to produce — without it the module wouldn't be recognized as
     * a proper extension at all.
     */
    @BuildStep
    public FeatureBuildItem buildSteps() {
        return new FeatureBuildItem("dgq-core-outbox");
    }

    /**
     * Registers {@code OutboxService}, {@code OutboxMetrics}, {@code OutboxProcessor},
     * {@code OutboxProcessingTransactions}, {@code OutboxHeadersSerializer}, and
     * {@code OutboxDisabledSkipPredicate} as CDI beans via {@link AdditionalBeanBuildItem}. All
     * six are already {@code @ApplicationScoped} in the runtime jar, but that annotation alone
     * isn't discoverable by ArC here:
     * {@code quarkus-outbox-core} ships without its own Jandex index (no
     * {@code jandex-maven-plugin}), so nothing would otherwise scan this jar for bean-defining
     * annotations. {@link AdditionalBeanBuildItem} tells ArC to register these classes directly,
     * independent of any index — see {@link #indexOutboxCore()} for the one case where an index
     * is still needed for a different consumer.
     * <p>
     * {@code OutboxProcessingTransactions} specifically needs to be a real, separately injected
     * CDI bean (not folded into {@code OutboxProcessor} as private methods): its
     * {@code @Transactional} methods only run in their own transaction when invoked through its
     * CDI client proxy, which requires it to be injected and called from another bean rather than
     * self-invoked.
     */
    @BuildStep
    public AdditionalBeanBuildItem additionalBuildStep() {
        return new AdditionalBeanBuildItem(OutboxService.class, OutboxMetrics.class, OutboxProcessor.class,
                OutboxProcessingTransactions.class, OutboxHeadersSerializer.class, OutboxDisabledSkipPredicate.class);
    }

    /**
     * {@code quarkus-outbox-core} has no embedded Jandex index of its own anymore (removed in
     * favor of this proper extension mechanism). {@link AdditionalBeanBuildItem} alone is
     * enough for ArC to register its beans, but {@code OutboxProcessor}'s {@code @Scheduled}
     * methods are discovered by the *separate* quarkus-scheduler-deployment extension, which
     * scans the build-time combined Jandex index — a class only reachable via
     * {@code AdditionalBeanBuildItem} is invisible to that scan. This build item tells Quarkus
     * to index the jar directly, exactly the scenario its own Javadoc describes ("used when a
     * dependency does not contain a marker file").
     */
    @BuildStep
    public IndexDependencyBuildItem indexOutboxCore() {
        return new IndexDependencyBuildItem("io.github.damiangrudzien", "quarkus-outbox-core");
    }

    /**
     * Storage-agnostic {@code OutboxConfig} sanity checks that don't need any particular
     * storage/publisher module on the classpath. Read via plain MicroProfile Config instead of
     * injecting {@code OutboxConfig} directly, since it's a runtime-phase mapping — this is a
     * best-effort, build-time check against whatever config sources are visible now (an env var
     * override at actual deployment could still change the final value), not a substitute for
     * runtime validation.
     */
    @BuildStep
    @Produce(ServiceStartBuildItem.class)
    public void validateOutboxConfig() {
        Config config = ConfigProvider.getConfig();

        int batchSize = config.getOptionalValue("outbox.polling.batch-size", Integer.class).orElse(100);
        if (batchSize <= 0) {
            throw new IllegalStateException(
                    "outbox.polling.batch-size must be positive, but was: " + batchSize);
        }

        int maxEventsPerAggregate = config.getOptionalValue("outbox.ordering.max-events-per-aggregate", Integer.class)
                .orElse(1);
        if (maxEventsPerAggregate < 1 || maxEventsPerAggregate > batchSize) {
            throw new IllegalStateException(
                    "outbox.ordering.max-events-per-aggregate must be between 1 and outbox.polling.batch-size ("
                            + batchSize + "), but was: " + maxEventsPerAggregate);
        }

        int maxAttempts = config.getOptionalValue("outbox.retry.max-attempts", Integer.class).orElse(5);
        if (maxAttempts <= 0) {
            throw new IllegalStateException(
                    "outbox.retry.max-attempts must be positive, but was: " + maxAttempts);
        }

        int retentionDays = config.getOptionalValue("outbox.cleanup.retention-days", Integer.class).orElse(7);
        if (retentionDays < 0) {
            throw new IllegalStateException(
                    "outbox.cleanup.retention-days must not be negative, but was: " + retentionDays);
        }

        int deadRetentionDays = config.getOptionalValue("outbox.cleanup.dead-retention-days", Integer.class)
                .orElse(30);
        if (deadRetentionDays < 0) {
            throw new IllegalStateException(
                    "outbox.cleanup.dead-retention-days must not be negative, but was: " + deadRetentionDays);
        }

        String pollingInterval = config.getOptionalValue("outbox.polling.interval", String.class).orElse("PT5S");
        try {
            Duration.parse(pollingInterval);
        } catch (DateTimeParseException e) {
            throw new IllegalStateException(
                    "outbox.polling.interval must be a valid ISO-8601 duration (e.g. PT5S), but was: "
                            + pollingInterval, e);
        }

        Duration drainMaxDuration;
        try {
            drainMaxDuration = config.getOptionalValue("outbox.polling.drain-max-duration", Duration.class)
                    .orElse(Duration.ofSeconds(5));
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException(
                    "outbox.polling.drain-max-duration must be a valid duration (e.g. PT5S), but was: "
                            + config.getConfigValue("outbox.polling.drain-max-duration").getRawValue(), e);
        }
        if (drainMaxDuration.isNegative()) {
            throw new IllegalStateException(
                    "outbox.polling.drain-max-duration must not be negative, but was: " + drainMaxDuration);
        }

        long publishTimeoutSeconds = config.getOptionalValue("outbox.publish.timeout-seconds", Long.class)
                .orElse(10L);
        if (publishTimeoutSeconds <= 0) {
            throw new IllegalStateException(
                    "outbox.publish.timeout-seconds must be positive, but was: " + publishTimeoutSeconds);
        }
    }
}
