package io.github.damiangrudzien.outbox.kafka;

import io.github.damiangrudzien.outbox.core.config.OutboxConfig;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Disposes;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;

import java.time.Duration;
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

    private final OutboxConfig.Kafka.Producer config;

    @Inject
    public KafkaProducerFactory(OutboxConfig config) {
        this.config = config.kafka().producer();
    }

    /**
     * Produces the singleton {@link KafkaProducer} bean injected into
     * {@link KafkaOutboxEventPublisher}, configured from {@code outbox.kafka.producer.*} with
     * a {@link StringSerializer} for both key and value.
     *
     * @return a ready-to-use {@link KafkaProducer}, shared for the lifetime of the application
     */
    @Produces
    @Singleton
    public KafkaProducer<String, String> kafkaProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, config.acks());
        props.put(ProducerConfig.RETRIES_CONFIG, config.retries());
        props.put(ProducerConfig.LINGER_MS_CONFIG, config.lingerMs());
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, config.enableIdempotence());
        config.clientId().ifPresent(id -> props.put(ProducerConfig.CLIENT_ID_CONFIG, id));

        log.info("Creating Kafka producer for outbox: bootstrapServers={}, acks={}, idempotence={}",
                config.bootstrapServers(), config.acks(), config.enableIdempotence());

        return new KafkaProducer<>(props);
    }

    /**
     * Closes the producer on container shutdown.
     * <p>
     * Without this, records still sitting in the producer's accumulator (the outbox uses
     * {@code linger.ms}, so there is almost always a buffer) are lost on a graceful shutdown.
     * {@code flush()} blocks until every buffered record has been acknowledged or has failed;
     * {@code close(Duration)} then bounds how long shutdown may hang if the broker is
     * unreachable — anything still pending after the timeout is aborted.
     */
    void closeProducer(@Disposes KafkaProducer<String, String> producer) {
        long closeTimeoutSeconds = config.closeTimeoutSeconds();
        log.info("Closing outbox Kafka producer (flushing buffered records, timeout={}s)...",
                closeTimeoutSeconds);
        try {
            producer.flush();
        } catch (Exception e) {
            log.warn("Failed to flush outbox Kafka producer during shutdown: {}", e.getMessage(), e);
        }
        try {
            producer.close(Duration.ofSeconds(closeTimeoutSeconds));
            log.info("Outbox Kafka producer closed.");
        } catch (Exception e) {
            log.warn("Failed to close outbox Kafka producer cleanly: {}", e.getMessage(), e);
        }
    }
}
