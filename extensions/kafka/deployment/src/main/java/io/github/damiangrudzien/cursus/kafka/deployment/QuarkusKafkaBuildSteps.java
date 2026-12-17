package io.github.damiangrudzien.cursus.kafka.deployment;

import io.github.damiangrudzien.cursus.core.config.OutboxBuildTimeConfig;
import io.github.damiangrudzien.cursus.core.deployment.OutboxPublisherBuildItem;
import io.github.damiangrudzien.cursus.kafka.KafkaOutboxEventPublisher;
import io.github.damiangrudzien.cursus.kafka.internal.KafkaProducerFactory;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.deployment.annotations.BuildProducer;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.annotations.Produce;
import io.quarkus.deployment.builditem.FeatureBuildItem;
import io.quarkus.deployment.builditem.ServiceStartBuildItem;
import org.eclipse.microprofile.config.Config;
import org.eclipse.microprofile.config.ConfigProvider;
import org.jboss.logging.Logger;

/**
 * Build steps of {@code cursus-kafka}.
 */
public class QuarkusKafkaBuildSteps {

    private static final Logger log = Logger.getLogger(QuarkusKafkaBuildSteps.class);

    private static final String KAFKA = "kafka";

    @BuildStep
    public FeatureBuildItem feature() {
        return new FeatureBuildItem("cursus-kafka");
    }

    @BuildStep
    public OutboxPublisherBuildItem publisher() {
        return new OutboxPublisherBuildItem(KAFKA);
    }

    /**
     * Only when Kafka is selected: the classes' {@code @IfBuildProperty} doesn't gate beans
     * registered this way, so with another publisher on the classpath both would be beans.
     */
    @BuildStep
    public void beans(OutboxBuildTimeConfig buildTimeConfig, BuildProducer<AdditionalBeanBuildItem> beans) {
        if (KAFKA.equals(buildTimeConfig.publisher().type())) {
            beans.produce(new AdditionalBeanBuildItem(KafkaOutboxEventPublisher.class, KafkaProducerFactory.class));
        }
    }

    /**
     * Warns when idempotence is off without limiting in-flight requests to 1: retries could then
     * reorder records within a partition. Not a failure, since a broker without idempotent producers
     * is a legitimate reason. Reads the config sources visible at build time.
     */
    @BuildStep
    @Produce(ServiceStartBuildItem.class)
    public void validateKafkaConfig(OutboxBuildTimeConfig buildTimeConfig) {
        if (!KAFKA.equals(buildTimeConfig.publisher().type())) {
            return;
        }
        Config config = ConfigProvider.getConfig();

        // A key under properties.* overrides its named counterpart, as in KafkaProducerFactory.
        boolean idempotenceEnabled = config
                .getOptionalValue("quarkus.cursus.kafka.producer.properties.enable.idempotence", Boolean.class)
                .or(() -> config.getOptionalValue("quarkus.cursus.kafka.producer.enable-idempotence", Boolean.class))
                .orElse(true);
        if (!idempotenceEnabled) {
            int maxInFlight = config.getOptionalValue(
                            "quarkus.cursus.kafka.producer.properties.max.in.flight.requests.per.connection", Integer.class)
                    .orElse(5);
            if (maxInFlight > 1) {
                log.warnf("Kafka producer idempotence is off without pinning "
                        + "quarkus.cursus.kafka.producer.properties.max.in.flight.requests.per.connection=1: "
                        + "Kafka's default of 5 in-flight requests per connection, combined with retries, "
                        + "can reorder records within a partition on a retry — silently breaking the "
                        + "per-aggregate delivery ordering this library otherwise guarantees.");
            }
        }
    }
}
