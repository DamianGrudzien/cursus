package io.github.quarkusoutbox.core.deployment;

import io.github.quarkusoutbox.core.monitoring.OutboxMetrics;
import io.github.quarkusoutbox.core.serialization.OutboxHeadersSerializer;
import io.github.quarkusoutbox.core.service.OutboxProcessor;
import io.github.quarkusoutbox.core.service.OutboxService;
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

public class QuarkusCoreBuildSteps {

    @BuildStep
    public FeatureBuildItem buildSteps() {
        return new FeatureBuildItem("dgq-core-outbox");
    }

    @BuildStep
    public AdditionalBeanBuildItem additionalBuildStep() {
        return new AdditionalBeanBuildItem(OutboxService.class, OutboxMetrics.class, OutboxProcessor.class,
                OutboxHeadersSerializer.class);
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
        return new IndexDependencyBuildItem("io.github.quarkus-outbox", "quarkus-outbox-core");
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

        long publishTimeoutSeconds = config.getOptionalValue("outbox.publish.timeout-seconds", Long.class)
                .orElse(10L);
        if (publishTimeoutSeconds <= 0) {
            throw new IllegalStateException(
                    "outbox.publish.timeout-seconds must be positive, but was: " + publishTimeoutSeconds);
        }
    }
}
