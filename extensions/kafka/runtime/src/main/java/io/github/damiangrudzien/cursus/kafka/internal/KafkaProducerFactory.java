package io.github.damiangrudzien.cursus.kafka.internal;

import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.kafka.KafkaOutboxEventPublisher;
import io.github.damiangrudzien.cursus.kafka.OutboxKafkaConfig;
import io.quarkus.arc.properties.IfBuildProperty;
import io.quarkus.runtime.Startup;
import io.smallrye.common.annotation.Identifier;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Disposes;
import jakarta.enterprise.inject.Produces;
import jakarta.inject.Inject;
import jakarta.inject.Singleton;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.jboss.logging.Logger;

import java.time.Duration;
import java.util.Properties;

/**
 * Creates the {@link KafkaProducer} of {@link KafkaOutboxEventPublisher}.
 */
@ApplicationScoped
@IfBuildProperty(name = "quarkus.cursus.publisher.type", stringValue = "kafka", enableIfMissing = true)
public class KafkaProducerFactory {

    private static final Logger log = Logger.getLogger(KafkaProducerFactory.class);

    /** The {@code @Identifier} of the outbox's own producer bean. */
    public static final String PRODUCER = "cursus-outbox";

    private final OutboxKafkaConfig.Producer config;
    private final Duration publishTimeout;

    @Inject
    public KafkaProducerFactory(OutboxKafkaConfig kafkaConfig, OutboxConfig config) {
        this.config = kafkaConfig.producer();
        this.publishTimeout = config.publish().timeout();
    }

    /**
     * Qualified: an unqualified {@code KafkaProducer<String, String>} bean would clash with an
     * application's own, or be injected in its place. Created at startup, so that a configuration
     * Kafka rejects stops the application instead of failing every publish.
     */
    @Produces
    @Startup
    @Singleton
    @Identifier(PRODUCER)
    public KafkaProducer<String, String> kafkaProducer() {
        Properties props = new Properties();
        props.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, config.bootstrapServers());
        props.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, StringSerializer.class.getName());
        props.put(ProducerConfig.ACKS_CONFIG, config.acks());
        config.retries().ifPresent(retries -> props.put(ProducerConfig.RETRIES_CONFIG, retries));
        props.put(ProducerConfig.LINGER_MS_CONFIG, (int) config.linger().toMillis());
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, config.enableIdempotence());
        config.clientId().ifPresent(id -> props.put(ProducerConfig.CLIENT_ID_CONFIG, id));

        // Last, so that a key set here overrides its named counterpart.
        props.putAll(config.properties());

        // Bounds how long send() can block the scheduler thread, e.g. on metadata of an unreachable
        // broker, which happens before any of the processor's own timeouts start.
        long maxBlockMillis = publishTimeout.toMillis();
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, maxBlockMillis);

        log.infof("Creating Kafka producer for outbox: bootstrapServers=%s, acks=%s, idempotence=%s, maxBlockMs=%s",
                config.bootstrapServers(), config.acks(), config.enableIdempotence(), maxBlockMillis);

        return new KafkaProducer<>(props);
    }

    /**
     * Sends what is still buffered and waits for the acks, within the close timeout. No
     * {@code flush()} first: it has no timeout, and with the broker down would hold shutdown for
     * {@code delivery.timeout.ms}.
     */
    void closeProducer(@Disposes @Identifier(PRODUCER) KafkaProducer<String, String> producer) {
        Duration closeTimeout = config.closeTimeout();
        log.infof("Closing outbox Kafka producer (sending buffered records, timeout=%s)...",
                closeTimeout);
        try {
            producer.close(closeTimeout);
            log.info("Outbox Kafka producer closed.");
        } catch (Exception e) {
            log.warnf(e, "Failed to close outbox Kafka producer cleanly: %s", e.getMessage());
        }
    }
}
