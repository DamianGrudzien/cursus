package io.github.quarkusoutbox.kafka.deployment;

import io.github.quarkusoutbox.kafka.KafkaOutboxEventPublisher;
import io.github.quarkusoutbox.kafka.KafkaProducerFactory;
import io.quarkus.arc.deployment.AdditionalBeanBuildItem;
import io.quarkus.deployment.annotations.BuildStep;
import io.quarkus.deployment.builditem.FeatureBuildItem;

public class QuarkusKafkaBuildSteps {

    @BuildStep
    public FeatureBuildItem buildSteps() {
        return new FeatureBuildItem("dgq-kafka-outbox");
    }

    @BuildStep
    public AdditionalBeanBuildItem additionalBuildStep() {
        return new AdditionalBeanBuildItem(KafkaOutboxEventPublisher.class, KafkaProducerFactory.class);
    }
}
