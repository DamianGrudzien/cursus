package io.github.damiangrudzien.outbox.jdbc.deployment;

import io.github.damiangrudzien.outbox.jdbc.JdbcConfigRules;
import io.github.damiangrudzien.outbox.jdbc.JdbcOutboxRecorder;
import io.github.damiangrudzien.outbox.jdbc.JdbcOutboxRepository;
import io.github.damiangrudzien.outbox.jdbc.devui.OutboxJdbcJsonRpcService;
import io.quarkus.deployment.IsDevelopment;
import io.quarkus.devui.spi.JsonRPCProvidersBuildItem;
import io.quarkus.devui.spi.page.CardPageBuildItem;
import io.quarkus.devui.spi.page.Page;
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
 * selector) at build time, and — in dev mode — the Dev UI card.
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
     * Dev UI card (dev mode only): a "Backlog" page with the {@code outbox.backlog.*} numbers, a
     * "FAILED events" page to see what's still due for retry, and a "DEAD events" page to inspect
     * and requeue DEAD events — all backed by {@link OutboxJdbcJsonRpcService}. The web components
     * live in this module's {@code src/main/resources/dev-ui}.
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
                .dynamicLabelJsonRPCMethodName("getFailedCount"));
        card.addPage(Page.webComponentPageBuilder()
                .title("DEAD events")
                .icon("font-awesome-solid:skull")
                .componentLink("qwc-outbox-dead.js")
                .dynamicLabelJsonRPCMethodName("getDeadCount"));
        return card;
    }

    @BuildStep(onlyIf = IsDevelopment.class)
    public JsonRPCProvidersBuildItem devUiJsonRpc() {
        return new JsonRPCProvidersBuildItem(OutboxJdbcJsonRpcService.class);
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

        JdbcConfigRules.checkLeaseLongerThanPublishTimeout(leaseDurationSeconds, publishTimeoutSeconds);
    }
}
