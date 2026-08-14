package io.github.quarkusoutbox.kafka;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Singleton;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.util.Optional;
import java.util.Properties;

/**
 * CDI factory that creates the {@link KafkaProducer} used by {@link KafkaOutboxEventPublisher}.
 * <p>
 * Configuration properties (prefix: {@code outbox.kafka.producer}):
 * <pre>
 * outbox.kafka.producer.bootstrap-servers=localhost:9092
 * outbox.kafka.producer.acks=all
 * outbox.kafka.producer.retries=3
 * outbox.kafka.producer.linger-ms=5
 * outbox.kafka.producer.enable-idempotence=true
 * </pre>
 */
@Slf4j
@ApplicationScoped
public class KafkaProducerFactory {

    @ConfigProperty(name = "outbox.kafka.producer.bootstrap-servers",
                    defaultValue = "localhost:9092")
    String bootstrapServers;

    @ConfigProperty(name = "outbox.kafka.producer.acks", defaultValue = "all")
    String acks;

    @ConfigProperty(name = "outbox.kafka.producer.retries", defaultValue = "3")
    int retries;

    @ConfigProperty(name = "outbox.kafka.producer.linger-ms", defaultValue = "5")
    int lingerMs;

    @ConfigProperty(name = "outbox.kafka.producer.enable-idempotence", defaultValue = "true")
    boolean enableIdempotence;

    @ConfigProperty(name = "outbox.kafka.producer.client-id")
    Optional<String> clientId;

    @Produces
    @Singleton
    public KafkaProducer<String, String> kafkaProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, acks);
        props.put(ProducerConfig.RETRIES_CONFIG, retries);
        props.put(ProducerConfig.LINGER_MS_CONFIG, lingerMs);
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, enableIdempotence);
        clientId.ifPresent(id -> props.put(ProducerConfig.CLIENT_ID_CONFIG, id));

        log.info("Creating Kafka producer for outbox: bootstrapServers={}, acks={}, idempotence={}",
                bootstrapServers, acks, enableIdempotence);

        return new KafkaProducer<>(props);
    }
}
