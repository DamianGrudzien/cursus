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
 * Build-time steps that turn {@code cursus-core} into a proper Quarkus extension:
 * registering the extension's {@link FeatureBuildItem}, exposing its runtime CDI beans to ArC,
 * making the runtime jar visible to sibling extensions' own Jandex-based build-time scans,
 * validating storage-agnostic {@code OutboxConfig} rules at build time and again at startup, the
 * optional integrations (the readiness check with {@code quarkus-smallrye-health}, trace
 * propagation with {@code quarkus-opentelemetry}), and — in dev mode — the Dev UI card.
 */
public class QuarkusCoreBuildSteps {

    // By name, not OutboxHealthCheck.class / OtelOutboxTracing.class - see healthCheck() and tracing().
    private static final String HEALTH_CHECK_CLASS =
            "io.github.damiangrudzien.cursus.core.internal.health.OutboxHealthCheck";
    private static final String OTEL_TRACING_CLASS =
            "io.github.damiangrudzien.cursus.core.internal.tracing.OtelOutboxTracing";

    /**
     * Registers this extension under the feature name {@code "cursus-core"}. This is what
     * makes {@code cursus-core} show up in Quarkus's "Installed Features" build report
     * and is what the {@code quarkus-extension-maven-plugin}-generated descriptor expects every
     * augmenting deployment module to produce — without it the module wouldn't be recognized as
     * a proper extension at all.
     */
    @BuildStep
    public FeatureBuildItem feature() {
        return new FeatureBuildItem("cursus-core");
    }

    /**
     * Registers the core beans ({@code OutboxService}, {@code OutboxMetrics},
     * {@code OutboxProcessor}, {@code OutboxProcessingTransactions}, {@code OutboxHeadersSerializer},
     * {@code OutboxDisabledSkipPredicate} and the default no-op {@code OutboxTracing}) explicitly.
     * {@link #indexOutboxCore()} makes {@code cursus-core} part of the bean archive too, so the
     * annotated classes would be discovered anyway; the explicit list keeps their registration
     * from depending on that, and documents what this module contributes. The flip side of being a
     * bean archive: a class whose dependencies are optional ({@code OutboxHealthCheck},
     * {@code OtelOutboxTracing}) carries no bean-defining annotation and is registered only when
     * its dependency is there (see {@link #healthCheck} and {@link #tracing}).
     * <p>
     * {@code OutboxProcessingTransactions} specifically needs to be a real, separately injected
     * CDI bean (not folded into {@code OutboxProcessor} as private methods): its
     * {@code @Transactional} methods only run in their own transaction when invoked through its
     * CDI client proxy, which requires it to be injected and called from another bean rather than
     * self-invoked.
     */
    @BuildStep
    public AdditionalBeanBuildItem beans() {
        return new AdditionalBeanBuildItem(OutboxService.class, OutboxMetrics.class, OutboxProcessor.class,
                OutboxProcessingTransactions.class, OutboxHeadersSerializer.class, OutboxDisabledSkipPredicate.class,
                NoopOutboxTracing.class);
    }

    /**
     * {@code cursus-core} has no embedded Jandex index of its own anymore (removed in
     * favor of this proper extension mechanism). {@link AdditionalBeanBuildItem} alone is
     * enough for ArC to register its beans, but {@code OutboxProcessor}'s {@code @Scheduled}
     * methods are discovered by the *separate* quarkus-scheduler-deployment extension, which
     * scans the build-time combined Jandex index — a class only reachable via
     * {@code AdditionalBeanBuildItem} is invisible to that scan. This build item tells Quarkus
     * to index the jar directly, exactly the scenario its own Javadoc describes ("used when a
     * dependency does not contain a marker file"). It also makes the jar part of the bean archive
     * (see {@link #beans()}).
     */
    @BuildStep
    public IndexDependencyBuildItem indexOutboxCore() {
        return new IndexDependencyBuildItem("io.github.damiangrudzien", "cursus-core");
    }

    /**
     * Storage-agnostic {@code OutboxConfig} sanity checks ({@link OutboxConfigRules}) that don't
     * need any particular storage/publisher module on the classpath. Read via plain MicroProfile
     * Config instead of injecting {@code OutboxConfig} directly, since it's a runtime-phase
     * mapping — this is a best-effort, build-time check against whatever config sources are
     * visible now; {@link #validateRuntimeOutboxConfig} repeats the same rules against the real
     * runtime values.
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
        OutboxConfigRules.checkDrainMaxDuration(
                duration(config, "quarkus.cursus.polling.drain-max-duration", Duration.ofSeconds(5)));
        OutboxConfigRules.checkPublishTimeout(duration(config, "quarkus.cursus.publish.timeout", Duration.ofSeconds(10)));
        OutboxConfigRules.checkHealthMaxOldestPendingAge(
                duration(config, "quarkus.cursus.health.max-oldest-pending-age", null));
        OutboxConfigRules.checkHealthMaxDead(
                config.getOptionalValue("quarkus.cursus.health.max-dead", Long.class).orElse(null));
    }

    /**
     * The "Cursus outbox" readiness check, for applications with {@code quarkus-smallrye-health}
     * (nothing consumes the item otherwise). By class name: the health API is an optional
     * dependency of {@code cursus-core}, so this module mustn't load the class.
     */
    @BuildStep
    public HealthBuildItem healthCheck(OutboxBuildTimeConfig buildTimeConfig) {
        return new HealthBuildItem(HEALTH_CHECK_CLASS, buildTimeConfig.health().enabled());
    }

    /**
     * OpenTelemetry trace propagation, when the application has an OpenTelemetry tracer (and
     * {@code quarkus.cursus.tracing.enabled}): {@code OtelOutboxTracing} replaces the default
     * no-op {@code OutboxTracing}. By class name, like the health check: the OpenTelemetry API is
     * an optional dependency of {@code cursus-core}.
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
     * Dev UI card (dev mode only): a "Backlog" page with the {@code cursus.backlog.*} numbers, a
     * "FAILED events" page to see what's still due for retry, and a "DEAD events" page to inspect
     * and requeue DEAD events — all backed by {@link OutboxJsonRpcService}, which only talks to the
     * {@code OutboxAdministration}/{@code OutboxStatsProvider} SPIs, so the card works with every
     * storage module. The web components live in this module's {@code src/main/resources/dev-ui}.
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
     * Repeats {@link #validateOutboxConfig}'s rules at startup against the real runtime
     * configuration: environment variables and config sources added at deployment
     * never reach the build-time check. {@code RUNTIME_INIT} + {@link ServiceStartBuildItem} —
     * the same mechanism as the JDBC table creation — makes it finish before {@code StartupEvent},
     * i.e. before the scheduler's first tick, so a bad value stops the application from starting
     * instead of surfacing as a failing job.
     */
    @BuildStep
    @Record(ExecutionTime.RUNTIME_INIT)
    public ServiceStartBuildItem validateRuntimeOutboxConfig(OutboxConfigRecorder recorder,
                                                             BeanContainerBuildItem beanContainer) {
        recorder.validate(beanContainer.getValue());
        return new ServiceStartBuildItem("outbox-config-validation");
    }

    /**
     * Validates {@code quarkus.cursus.repository.type} against whichever storage modules actually
     * announced themselves via {@link OutboxStorageBuildItem} — avoids every storage module
     * hardcoding its own check against a literal name, which couldn't scale to a second storage
     * module without the two depending on each other.
     * <p>
     * Declaring the {@code List<OutboxStorageBuildItem>} parameter is enough for Quarkus to defer
     * this step until every producer across the augmentation classpath (every storage module's
     * own deployment steps) has run — no explicit ordering annotation needed for a
     * {@code MultiBuildItem}.
     * <p>
     * Skips validation entirely when the list is empty: that happens in a deployment-module-only
     * test context with no storage module on the classpath at all (e.g. this module's own
     * {@code InvalidBatchSizeConfigTest}-style tests), where there is nothing to validate against
     * and no storage bean to register anyway — not a real app missing a storage module, which
     * would instead fail later at CDI injection of {@code OutboxRepository} into
     * {@code OutboxService}.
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
     * Validates {@code quarkus.cursus.publisher.type} against the publisher modules on the
     * classpath (each announces itself via {@link OutboxPublisherBuildItem}) - the publisher
     * counterpart of {@link #validateRepositoryType}, with the same rationale; skipped when no
     * publisher module is on the classpath (deployment-module-only tests).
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
