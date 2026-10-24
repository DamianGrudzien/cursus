package io.github.damiangrudzien.cursus.integration.tests;

import io.quarkus.test.common.QuarkusTestResourceLifecycleManager;
import org.testcontainers.kafka.KafkaContainer;

import java.util.Map;

/**
 * Starts a real Kafka broker for {@link EndToEndOutboxKafkaIT} and {@link PackagedEndToEndIT}, and
 * publishes its address under Quarkus's standard {@code kafka.bootstrap.servers} — the same key
 * Kafka Dev Services uses. The library's own {@code quarkus.cursus.kafka.producer.bootstrap-servers} is
 * deliberately left unset, so these tests also cover its {@code ${kafka.bootstrap.servers:...}}
 * default. Kafka Dev Services is disabled for tests in this module's application.properties: test
 * resources start after Dev Services, so it would otherwise start a second, unused broker.
 * <p>
 * Not Kafka Dev Services itself: {@link PackagedEndToEndIT} is a {@code @QuarkusIntegrationTest},
 * which can't inject config from the application under test, so the test side needs the broker
 * address from {@link #bootstrapServers()}.
 */
public class QuarkusTestResKafka implements QuarkusTestResourceLifecycleManager {

    // Static so a @QuarkusIntegrationTest — which can't inject config from the application under
    // test — can still reach the broker from the test side.
    private static volatile String bootstrapServers;

    private KafkaContainer kafkaContainer;

    static String bootstrapServers() {
        return bootstrapServers;
    }

    @Override
    public Map<String, String> start() {
        kafkaContainer = new KafkaContainer("apache/kafka:3.8.0");
        kafkaContainer.start();
        bootstrapServers = kafkaContainer.getBootstrapServers();
        return Map.of("kafka.bootstrap.servers", bootstrapServers);
    }

    @Override
    public void stop() {
        if (kafkaContainer != null) {
            kafkaContainer.stop();
        }
    }
}
