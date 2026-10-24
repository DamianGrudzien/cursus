package io.github.damiangrudzien.cursus.rabbitmq.deployment;

import io.github.damiangrudzien.cursus.core.config.OutboxBuildTimeConfig;
import io.github.damiangrudzien.cursus.core.deployment.OutboxPublisherBuildItem;
import io.github.damiangrudzien.cursus.rabbitmq.RabbitmqOutboxEventPublisher;
import io.github.damiangrudzien.cursus.rabbitmq.internal.RabbitmqConfirmingChannel;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.annotations.Produce;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.deployment.builditem.ServiceStartBuildItem;
import io.quarkus.deployment.builditem.nativeimage.RuntimeInitializedPackageBuildItem;
import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.config.ConfigProvider;
import org.jboss.logging.Logger;

/**
 * Build-time steps for the {@code cursus-rabbitmq} extension: the feature, the publisher name
 * {@code "rabbitmq"} for {@code quarkus.cursus.publisher.type}, the CDI beans, and checks of
 * the {@code quarkus.cursus.rabbitmq.*} values visible at build time.
 */
public class QuarkusRabbitmqBuildSteps {

    private static final Logger log = Logger.getLogger(QuarkusRabbitmqBuildSteps.class);

    private static final String RABBITMQ = "rabbitmq";

    @BuildStep
    public FeatureBuildItem feature() {
        return new FeatureBuildItem("cursus-rabbitmq");
    }

    /** See {@code QuarkusCoreBuildSteps.validatePublisherType}. */
    @BuildStep
    public OutboxPublisherBuildItem publisher() {
        return new OutboxPublisherBuildItem(RABBITMQ);
    }

    /**
     * Registers the publisher and its channel as CDI beans (this jar has no Jandex index, so their
     * annotations are not scanned otherwise) - only with {@code quarkus.cursus.publisher.type=rabbitmq}:
     * see {@code QuarkusKafkaBuildSteps.beans} for why this step, not the
     * {@code @IfBuildProperty} on the classes, is the gate.
     */
    @BuildStep
    public void beans(OutboxBuildTimeConfig buildTimeConfig, BuildProducer<AdditionalBeanBuildItem> beans) {
        if (RABBITMQ.equals(buildTimeConfig.publisher().type())) {
            beans.produce(new AdditionalBeanBuildItem(RabbitmqOutboxEventPublisher.class, RabbitmqConfirmingChannel.class));
        }
    }

    /**
     * The RabbitMQ client builds random and SecureRandom-backed state (e.g. its id generator) in
     * static initializers, which must not be baked into a native image.
     */
    @BuildStep
    public RuntimeInitializedPackageBuildItem nativeRuntimeInit() {
        return new RuntimeInitializedPackageBuildItem("com.rabbitmq.client");
    }

    /**
     * Warns when {@code mandatory=false} lets unroutable events count as published. Read through
     * plain MicroProfile Config (the mapping is a runtime one) - best-effort against the sources
     * visible at build time, like every build-time check here. (An unknown
     * {@code exchange-type} needs no check here: it is an enum, which the config mapping itself
     * rejects at startup.)
     */
    @BuildStep
    @Produce(ServiceStartBuildItem.class)
    public void validateRabbitmqConfig(OutboxBuildTimeConfig buildTimeConfig) {
        if (!RABBITMQ.equals(buildTimeConfig.publisher().type())) {
            return;
        }
        Config config = ConfigProvider.getConfig();
        if (!config.getOptionalValue("quarkus.cursus.rabbitmq.mandatory", Boolean.class).orElse(true)) {
            log.warn("quarkus.cursus.rabbitmq.mandatory=false: a message no queue is bound for is dropped by the "
                    + "broker, and its event is still marked PUBLISHED.");
        }
    }
}
