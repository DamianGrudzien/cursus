package io.github.damiangrudzien.outbox.kafka.deployment;

import io.github.damiangrudzien.outbox.kafka.KafkaOutboxEventPublisher;
import io.github.damiangrudzien.outbox.kafka.KafkaProducerFactory;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.FeatureBuildItem;

/**
 * Build-time steps for the {@code quarkus-outbox-kafka} extension: registering the
 * {@link FeatureBuildItem} and exposing its publisher beans to ArC. Unlike
 * {@code quarkus-outbox-core-deployment}/{@code quarkus-outbox-jdbc-deployment}, this module
 * does not yet validate any {@code outbox.kafka.*} config at build time
 * and doesn't need an {@code IndexDependencyBuildItem} for the runtime jar,
 * since neither of its beans has anything (e.g. a {@code @Scheduled} method) that another
 * extension's own build-time index scan would need to discover.
 */
public class QuarkusKafkaBuildSteps {

    /**
     * Registers this extension under the feature name {@code "dgq-kafka-outbox"} — see
     * {@code QuarkusCoreBuildSteps.buildSteps()} for why every extension deployment module
     * needs to produce one of these.
     */
    @BuildStep
    public FeatureBuildItem buildSteps() {
        return new FeatureBuildItem("dgq-kafka-outbox");
    }

    /**
     * Registers {@code KafkaOutboxEventPublisher} and {@code KafkaProducerFactory} as CDI beans
     * via {@link AdditionalBeanBuildItem}, for the same reason as the other outbox modules: this
     * jar ships without its own Jandex index, so the {@code @ApplicationScoped} annotations on
     * these classes are never scanned unless ArC is told about them explicitly here. This also
     * covers {@code KafkaProducerFactory}'s {@code @Produces} method, since ArC processes
     * producer methods of any bean class it's told about regardless of how that class was
     * registered.
     */
    @BuildStep
    public AdditionalBeanBuildItem additionalBuildStep() {
        return new AdditionalBeanBuildItem(KafkaOutboxEventPublisher.class, KafkaProducerFactory.class);
    }
}
