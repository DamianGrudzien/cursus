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
 * Build-time steps for the {@code cursus-kafka} extension: registering the
 * {@link FeatureBuildItem}, exposing its publisher beans to ArC, and a best-effort
 * {@code quarkus.cursus.kafka.*} config sanity check. Doesn't need an {@code IndexDependencyBuildItem}
 * for the runtime jar, since neither of its beans has anything (e.g. a {@code @Scheduled} method)
 * that another extension's own build-time index scan would need to discover.
 */
public class QuarkusKafkaBuildSteps {

    private static final Logger log = Logger.getLogger(QuarkusKafkaBuildSteps.class);

    private static final String KAFKA = "kafka";

    /**
     * Registers this extension under the feature name {@code "cursus-kafka"} — see
     * {@code QuarkusCoreBuildSteps.feature()} for why every extension deployment module
     * needs to produce one of these.
     */
    @BuildStep
    public FeatureBuildItem feature() {
        return new FeatureBuildItem("cursus-kafka");
    }

    /**
     * Announces {@code "kafka"} as a recognized {@code quarkus.cursus.publisher.type} value - see
     * {@code QuarkusCoreBuildSteps.validatePublisherType}.
     */
    @BuildStep
    public OutboxPublisherBuildItem publisher() {
        return new OutboxPublisherBuildItem(KAFKA);
    }

    /**
     * Registers {@code KafkaOutboxEventPublisher} and {@code KafkaProducerFactory} as CDI beans
     * via {@link AdditionalBeanBuildItem}, for the same reason as the other outbox modules: this
     * jar ships without its own Jandex index, so the {@code @ApplicationScoped} annotations on
     * these classes are never scanned unless ArC is told about them explicitly here. This also
     * covers {@code KafkaProducerFactory}'s {@code @Produces} method, since ArC processes
     * producer methods of any bean class it's told about regardless of how that class was
     * registered.
     * <p>
     * Only when Kafka is the selected publisher ({@code quarkus.cursus.publisher.type}, default
     * {@code kafka}): with another publisher module on the classpath too, both publishers would
     * otherwise be beans. The {@code @IfBuildProperty} on the classes doesn't do it for beans
     * registered this way - it is evaluated against the bean archive index, which a jar without a
     * Jandex index isn't part of - so this step is the gate.
     */
    @BuildStep
    public void beans(OutboxBuildTimeConfig buildTimeConfig, BuildProducer<AdditionalBeanBuildItem> beans) {
        if (KAFKA.equals(buildTimeConfig.publisher().type())) {
            beans.produce(new AdditionalBeanBuildItem(KafkaOutboxEventPublisher.class, KafkaProducerFactory.class));
        }
    }

    /**
     * Warns (does not fail the build) when {@code quarkus.cursus.kafka.producer.enable-idempotence=false}
     * is set without also pinning {@code max.in.flight.requests.per.connection} down to 1 via
     * {@code quarkus.cursus.kafka.producer.properties.max.in.flight.requests.per.connection}. Without
     * idempotence, Kafka's own default of 5 in-flight requests per connection combined with
     * retries can reorder records within a partition on a retry — silently invalidating the
     * per-aggregate delivery ordering this library otherwise guarantees end-to-end. A WARN, not a
     * hard failure, because disabling idempotence together with an explicit max-in-flight of 1 is
     * a legitimate, deliberate choice for a broker that doesn't support idempotent producers.
     * Read via plain MicroProfile Config rather than injecting {@code OutboxConfig} directly,
     * since it's a runtime-phase mapping — best-effort against whatever config sources are
     * visible at build time, same caveat as every other build-time check in this repo.
     */
    @BuildStep
    @Produce(ServiceStartBuildItem.class)
    public void validateKafkaConfig(OutboxBuildTimeConfig buildTimeConfig) {
        if (!KAFKA.equals(buildTimeConfig.publisher().type())) {
            return;
        }
        Config config = ConfigProvider.getConfig();

        boolean idempotenceEnabled = config
                .getOptionalValue("quarkus.cursus.kafka.producer.enable-idempotence", Boolean.class)
                .orElse(true);
        if (!idempotenceEnabled) {
            int maxInFlight = config.getOptionalValue(
                            "quarkus.cursus.kafka.producer.properties.max.in.flight.requests.per.connection", Integer.class)
                    .orElse(5);
            if (maxInFlight > 1) {
                log.warnf("quarkus.cursus.kafka.producer.enable-idempotence=false without pinning "
                        + "quarkus.cursus.kafka.producer.properties.max.in.flight.requests.per.connection=1: "
                        + "Kafka's default of 5 in-flight requests per connection, combined with retries, "
                        + "can reorder records within a partition on a retry — silently breaking the "
                        + "per-aggregate delivery ordering this library otherwise guarantees.");
            }
        }
    }
}
