package io.github.damiangrudzien.outbox.integration.tests;

import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;
import org.testcontainers.kafka.KafkaContainer;

import java.util.Map;

/**
 * Starts a real Kafka broker for {@link EndToEndOutboxKafkaIT}, and points this library's own
 * {@code outbox.kafka.producer.bootstrap-servers} at it directly.
 * <p>
 * Not Quarkus's built-in Kafka Dev Services: Dev Services publishes the broker address under the
 * standard {@code kafka.bootstrap.servers} property (for SmallRye Reactive Messaging/`@Channel`
 * consumers), but {@link io.github.damiangrudzien.outbox.kafka.KafkaProducerFactory} reads its
 * own separate {@code outbox.kafka.producer.bootstrap-servers} property — Dev Services has no
 * reason to also populate that custom key, so relying on it would leave the producer pointed at
 * its {@code localhost:9092} default. A manually-managed Testcontainer sidesteps that mismatch by
 * setting the property this library actually reads.
 */
public class QuarkusTestResKafka implements QuarkusTestResourceLifecycleManager {

    private KafkaContainer kafkaContainer;

    @Override
    public Map<String, String> start() {
        kafkaContainer = new KafkaContainer("apache/kafka:3.8.0");
        kafkaContainer.start();
        return Map.of("outbox.kafka.producer.bootstrap-servers", kafkaContainer.getBootstrapServers());
    }

    @Override
    public void stop() {
        if (kafkaContainer != null) {
            kafkaContainer.stop();
        }
    }
}
