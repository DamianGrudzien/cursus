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
 * Build steps of {@code cursus-rabbitmq}.
 */
public class QuarkusRabbitmqBuildSteps {

    private static final Logger log = Logger.getLogger(QuarkusRabbitmqBuildSteps.class);

    private static final String RABBITMQ = "rabbitmq";

    @BuildStep
    public FeatureBuildItem feature() {
        return new FeatureBuildItem("cursus-rabbitmq");
    }

    @BuildStep
    public OutboxPublisherBuildItem publisher() {
        return new OutboxPublisherBuildItem(RABBITMQ);
    }

    /**
     * Only when RabbitMQ is selected: see {@code QuarkusKafkaBuildSteps.beans}.
     */
    @BuildStep
    public void beans(OutboxBuildTimeConfig buildTimeConfig, BuildProducer<AdditionalBeanBuildItem> beans) {
        if (RABBITMQ.equals(buildTimeConfig.publisher().type())) {
            beans.produce(new AdditionalBeanBuildItem(RabbitmqOutboxEventPublisher.class, RabbitmqConfirmingChannel.class));
        }
    }

    /**
     * The client builds SecureRandom-backed state in static initializers, which must not be baked
     * into a native image. Only when RabbitMQ is selected, like its beans.
     */
    @BuildStep
    public void nativeRuntimeInit(OutboxBuildTimeConfig buildTimeConfig,
                                  BuildProducer<RuntimeInitializedPackageBuildItem> runtimeInit) {
        if (RABBITMQ.equals(buildTimeConfig.publisher().type())) {
            runtimeInit.produce(new RuntimeInitializedPackageBuildItem("com.rabbitmq.client"));
        }
    }

    /**
     * Warns when {@code mandatory=false} lets unroutable events count as published. Reads the config
     * sources visible at build time.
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
