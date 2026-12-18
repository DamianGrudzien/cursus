package io.github.damiangrudzien.cursus.core.deployment;

import io.github.damiangrudzien.cursus.core.config.OutboxBuildTimeConfig;
import io.github.damiangrudzien.cursus.core.internal.OutboxDisabledSkipPredicate;
import io.github.damiangrudzien.cursus.core.internal.OutboxHeadersSerializer;
import io.github.damiangrudzien.cursus.core.internal.OutboxMetrics;
import io.github.damiangrudzien.cursus.core.internal.OutboxProcessingTransactions;
import io.github.damiangrudzien.cursus.core.internal.OutboxProcessor;
import io.github.damiangrudzien.cursus.core.internal.config.OutboxConfigRecorder;
import io.github.damiangrudzien.cursus.core.internal.config.OutboxConfigRules;
import io.github.damiangrudzien.cursus.core.internal.devui.OutboxJsonRpcService;
import io.github.damiangrudzien.cursus.core.internal.tracing.NoopOutboxTracing;
import io.github.damiangrudzien.cursus.core.service.OutboxService;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.arc.deployment.BeanContainerBuildItem;
import io.quarkus.arc.processor.DotNames;
import io.quarkus.deployment.Capabilities;
import io.quarkus.deployment.Capability;
import io.quarkus.deployment.IsDevelopment;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.annotations.ExecutionTime;
import io.quarkus.deployment.annotations.Produce;
import io.quarkus.deployment.annotations.Record;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.deployment.builditem.IndexDependencyBuildItem;
import io.quarkus.deployment.builditem.ServiceStartBuildItem;
import io.quarkus.devui.spi.JsonRPCProvidersBuildItem;
import io.quarkus.devui.spi.page.CardPageBuildItem;
import io.quarkus.devui.spi.page.Page;
import io.quarkus.smallrye.health.deployment.spi.HealthBuildItem;
import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.config.ConfigProvider;

import java.time.Duration;
import java.util.List;

/**
 * Build steps of {@code cursus-core}: its beans, config validation, the optional health and tracing
 * integrations, and the Dev UI card.
 */
public class QuarkusCoreBuildSteps {

    // By name, not OutboxHealthCheck.class / OtelOutboxTracing.class - see healthCheck() and tracing().
    private static final String HEALTH_CHECK_CLASS =
            "io.github.damiangrudzien.cursus.core.internal.health.OutboxHealthCheck";
    private static final String OTEL_TRACING_CLASS =
            "io.github.damiangrudzien.cursus.core.internal.tracing.OtelOutboxTracing";

    @BuildStep
    public FeatureBuildItem feature() {
        return new FeatureBuildItem("cursus-core");
    }

    /**
     * The core beans. {@link #indexOutboxCore()} would discover the annotated ones too; the list
     * keeps registration from depending on that. A class with an optional dependency carries no
     * bean-defining annotation, because in a bean archive it would become a bean without that
     * dependency: {@link #healthCheck} and {@link #tracing} register those.
     */
    @BuildStep
    public AdditionalBeanBuildItem beans() {
        return new AdditionalBeanBuildItem(OutboxService.class, OutboxMetrics.class, OutboxProcessor.class,
                OutboxProcessingTransactions.class, OutboxHeadersSerializer.class, OutboxDisabledSkipPredicate.class,
                NoopOutboxTracing.class);
    }

    /**
     * Indexes the jar: {@code quarkus-scheduler} finds {@code @Scheduled} methods in the build's
     * combined index, and classes known only from {@link AdditionalBeanBuildItem} aren't in it. This
     * also makes the jar a bean archive.
     */
    @BuildStep
    public IndexDependencyBuildItem indexOutboxCore() {
        return new IndexDependencyBuildItem("io.github.damiangrudzien", "cursus-core");
    }

    /**
     * Checks {@link OutboxConfigRules} against the config sources visible at build time, through
     * plain MicroProfile Config: {@code OutboxConfig} is a runtime mapping.
     * {@link #validateRuntimeOutboxConfig} repeats this with the real values.
     */
    @BuildStep
    @Produce(ServiceStartBuildItem.class)
    public void validateOutboxConfig() {
        Config config = ConfigProvider.getConfig();

        int batchSize = config.getOptionalValue("quarkus.cursus.polling.batch-size", Integer.class).orElse(100);
        OutboxConfigRules.checkBatchSize(batchSize);
        OutboxConfigRules.checkMaxEventsPerAggregate(
                config.getOptionalValue("quarkus.cursus.ordering.max-events-per-aggregate", Integer.class).orElse(20));
        OutboxConfigRules.checkMaxAttempts(
                config.getOptionalValue("quarkus.cursus.retry.max-attempts", Integer.class).orElse(10));
        Duration retryBaseDelay = duration(config, "quarkus.cursus.retry.base-delay", Duration.ofMinutes(1));
        OutboxConfigRules.checkRetryBaseDelay(retryBaseDelay);
        OutboxConfigRules.checkRetryMaxDelay(
                duration(config, "quarkus.cursus.retry.max-delay", Duration.ofMinutes(15)), retryBaseDelay);
        OutboxConfigRules.checkRetention(duration(config, "quarkus.cursus.cleanup.retention", Duration.ofDays(7)));
        OutboxConfigRules.checkDeadRetention(
                duration(config, "quarkus.cursus.cleanup.dead-retention", Duration.ofDays(30)));
        OutboxConfigRules.checkCleanupBatchSize(
                config.getOptionalValue("quarkus.cursus.cleanup.batch-size", Integer.class).orElse(1000));
        OutboxConfigRules.checkPollingInterval(
                config.getOptionalValue("quarkus.cursus.polling.interval", String.class).orElse("PT5S"));
        OutboxConfigRules.checkStatsInterval(
                config.getOptionalValue("quarkus.cursus.metrics.stats-interval", String.class).orElse("PT30S"));
        OutboxConfigRules.checkDrainMaxDuration(
                duration(config, "quarkus.cursus.polling.drain-max-duration", Duration.ofSeconds(5)));
        OutboxConfigRules.checkPublishTimeout(duration(config, "quarkus.cursus.publish.timeout",
                Duration.parse(OutboxConfigRules.DEFAULT_PUBLISH_TIMEOUT)));
        OutboxConfigRules.checkHealthMaxOldestPendingAge(
                duration(config, "quarkus.cursus.health.max-oldest-pending-age", null));
        OutboxConfigRules.checkHealthMaxDead(
                config.getOptionalValue("quarkus.cursus.health.max-dead", Long.class).orElse(null));
    }

    /**
     * By class name: the health API is an optional dependency, so this module mustn't load the class.
     */
    @BuildStep
    public HealthBuildItem healthCheck(OutboxBuildTimeConfig buildTimeConfig) {
        return new HealthBuildItem(HEALTH_CHECK_CLASS, buildTimeConfig.health().enabled());
    }

    /**
     * By class name, like {@link #healthCheck}: the OpenTelemetry API is an optional dependency.
     */
    @BuildStep
    public void tracing(Capabilities capabilities, OutboxBuildTimeConfig buildTimeConfig,
                        BuildProducer<AdditionalBeanBuildItem> beans) {
        if (buildTimeConfig.tracing().enabled() && capabilities.isPresent(Capability.OPENTELEMETRY_TRACER)) {
            beans.produce(AdditionalBeanBuildItem.builder()
                    .addBeanClass(OTEL_TRACING_CLASS)
                    .setDefaultScope(DotNames.SINGLETON)
                    .setUnremovable()
                    .build());
        }
    }

    /**
     * The Dev UI card: backlog, FAILED events, and DEAD events with their requeue action.
     */
    @BuildStep(onlyIf = IsDevelopment.class)
    public CardPageBuildItem devUiCard() {
        CardPageBuildItem card = new CardPageBuildItem();
        card.addPage(Page.webComponentPageBuilder()
                .title("Backlog")
                .icon("font-awesome-solid:inbox")
                .componentLink("qwc-outbox-backlog.js"));
        card.addPage(Page.webComponentPageBuilder()
                .title("FAILED events")
                .icon("font-awesome-solid:triangle-exclamation")
                .componentLink("qwc-outbox-failed.js")
                .streamingLabelJsonRPCMethodName("streamFailedCount"));
        card.addPage(Page.webComponentPageBuilder()
                .title("DEAD events")
                .icon("font-awesome-solid:skull")
                .componentLink("qwc-outbox-dead.js")
                .streamingLabelJsonRPCMethodName("streamDeadCount"));
        return card;
    }

    @BuildStep(onlyIf = IsDevelopment.class)
    public JsonRPCProvidersBuildItem devUiJsonRpc() {
        return new JsonRPCProvidersBuildItem(OutboxJsonRpcService.class);
    }

    /**
     * Repeats {@link #validateOutboxConfig} at startup with the real values. Finishing before
     * {@code StartupEvent} means before the scheduler's first tick, so a bad value stops the
     * application instead of failing a job.
     */
    @BuildStep
    @Record(ExecutionTime.RUNTIME_INIT)
    public ServiceStartBuildItem validateRuntimeOutboxConfig(OutboxConfigRecorder recorder,
                                                             BeanContainerBuildItem beanContainer) {
        recorder.validate(beanContainer.getValue());
        return new ServiceStartBuildItem("outbox-config-validation");
    }

    /**
     * Checks {@code quarkus.cursus.repository.type} against the storage modules on the classpath.
     * No storage at all means a deployment-only test: a real application without one fails on the
     * injection of {@code OutboxRepository}.
     */
    @BuildStep
    @Produce(ServiceStartBuildItem.class)
    public void validateRepositoryType(List<OutboxStorageBuildItem> storageModules,
                                       OutboxBuildTimeConfig buildTimeConfig) {
        if (storageModules.isEmpty()) {
            return;
        }

        String repositoryType = buildTimeConfig.repository().type();

        List<String> available = storageModules.stream().map(OutboxStorageBuildItem::getName).toList();
        if (!available.contains(repositoryType)) {
            throw new IllegalStateException("quarkus.cursus.repository.type=" + repositoryType
                    + " is not provided by any storage module on the classpath (available: "
                    + String.join(", ", available) + "). Add the matching "
                    + "storage module, or fix the property.");
        }
    }

    /**
     * Checks {@code quarkus.cursus.publisher.type}, like {@link #validateRepositoryType}.
     */
    @BuildStep
    @Produce(ServiceStartBuildItem.class)
    public void validatePublisherType(List<OutboxPublisherBuildItem> publisherModules,
                                      OutboxBuildTimeConfig buildTimeConfig) {
        if (publisherModules.isEmpty()) {
            return;
        }

        String publisherType = buildTimeConfig.publisher().type();

        List<String> available = publisherModules.stream().map(OutboxPublisherBuildItem::getName).toList();
        if (!available.contains(publisherType)) {
            throw new IllegalStateException("quarkus.cursus.publisher.type=" + publisherType
                    + " is not provided by any publisher module on the classpath (available: "
                    + String.join(", ", available) + "). Add the matching publisher module, or set "
                    + "the property" + (available.size() == 1 ? " to " + available.get(0) : "") + ".");
        }
    }

    private static Duration duration(Config config, String key, Duration defaultValue) {
        try {
            return config.getOptionalValue(key, Duration.class).orElse(defaultValue);
        } catch (IllegalArgumentException e) {
            throw new IllegalStateException(key + " must be a valid duration (e.g. PT5S), but was: "
                    + config.getConfigValue(key).getRawValue(), e);
        }
    }
}
