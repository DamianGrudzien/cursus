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

import java.util.Set;

/**
 * Build-time steps for the {@code cursus-rabbitmq} extension: the feature, the publisher name
 * {@code "rabbitmq"} for {@code quarkus.cursus.publisher.type}, the CDI beans, and checks of
 * the {@code quarkus.cursus.rabbitmq.*} values visible at build time.
 */
public class QuarkusRabbitmqBuildSteps {

    private static final Logger LOG = Logger.getLogger(QuarkusRabbitmqBuildSteps.class);

    private static final Set<String> EXCHANGE_TYPES = Set.of("topic", "direct", "fanout", "headers");

    @BuildStep
    public FeatureBuildItem feature() {
        return new FeatureBuildItem("cursus-rabbitmq");
    }

    /** See {@code QuarkusCoreBuildSteps.validatePublisherType}. */
    @BuildStep
    public OutboxPublisherBuildItem publisher() {
        return new OutboxPublisherBuildItem("rabbitmq");
    }

    /**
     * Registers the publisher and its channel as CDI beans (this jar has no Jandex index, so their
     * annotations are not scanned otherwise) - only with {@code quarkus.cursus.publisher.type=rabbitmq}:
     * see {@code QuarkusKafkaBuildSteps.additionalBuildStep} for why this step, not the
     * {@code @IfBuildProperty} on the classes, is the gate.
     */
    @BuildStep
    public void beans(OutboxBuildTimeConfig buildTimeConfig, BuildProducer<AdditionalBeanBuildItem> beans) {
        if ("rabbitmq".equals(buildTimeConfig.publisher().type())) {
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
     * Fails the build for an exchange type RabbitMQ doesn't know, and warns when
     * {@code mandatory=false} lets unroutable events count as published. Read through plain
     * MicroProfile Config (the mapping is a runtime one) - best-effort against the sources
     * visible at build time, like every build-time check here.
     */
    @BuildStep
    @Produce(ServiceStartBuildItem.class)
    public void validateRabbitmqConfig() {
        Config config = ConfigProvider.getConfig();
        if (!"rabbitmq".equals(config.getOptionalValue("quarkus.cursus.publisher.type", String.class).orElse("kafka"))) {
            return;
        }
        String exchangeType = config.getOptionalValue("quarkus.cursus.rabbitmq.exchange-type", String.class).orElse("topic");
        if (!EXCHANGE_TYPES.contains(exchangeType)) {
            throw new IllegalStateException("quarkus.cursus.rabbitmq.exchange-type must be one of " + EXCHANGE_TYPES
                    + ", but was: " + exchangeType);
        }
        if (!config.getOptionalValue("quarkus.cursus.rabbitmq.mandatory", Boolean.class).orElse(true)) {
            LOG.warn("quarkus.cursus.rabbitmq.mandatory=false: a message no queue is bound for is dropped by the "
                    + "broker, and its event is still marked PUBLISHED.");
        }
    }
}
