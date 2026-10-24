package io.github.damiangrudzien.cursus.kafka.internal;

import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.kafka.KafkaOutboxEventPublisher;
import io.github.damiangrudzien.cursus.kafka.OutboxKafkaConfig;
import io.quarkus.arc.properties.IfBuildProperty;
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
 * CDI factory that creates the {@link KafkaProducer} used by {@link KafkaOutboxEventPublisher}.
 * <p>
 * Configuration properties (prefix: {@code quarkus.cursus.kafka.producer}):
 * <pre>
 * # default: ${kafka.bootstrap.servers:localhost:9092}
 * quarkus.cursus.kafka.producer.bootstrap-servers=broker:9092
 * quarkus.cursus.kafka.producer.acks=all
 * quarkus.cursus.kafka.producer.linger=PT0.005S
 * quarkus.cursus.kafka.producer.enable-idempotence=true
 * </pre>
 * The producer's {@code max.block.ms} is not independently configurable here — it is always
 * derived from {@code quarkus.cursus.publish.timeout}, so the whole cycle's publish budget stays
 * governed by one property (see that property's Javadoc on {@code OutboxConfig.Publish}).
 * {@code retries} is left at the Kafka client's own default ({@code Integer.MAX_VALUE}, bounded by
 * {@code delivery.timeout.ms}) unless {@code quarkus.cursus.kafka.producer.retries} is set
 * explicitly — see that property's Javadoc for why. Anything else the named properties above don't
 * cover can be set via {@code quarkus.cursus.kafka.producer.properties.*} (see
 * {@link OutboxKafkaConfig.Producer#properties()}).
 */
@ApplicationScoped
@IfBuildProperty(name = "quarkus.cursus.publisher.type", stringValue = "kafka", enableIfMissing = true)
public class KafkaProducerFactory {

    private static final Logger log = Logger.getLogger(KafkaProducerFactory.class);

    private final OutboxKafkaConfig.Producer config;
    private final Duration publishTimeout;

    @Inject
    public KafkaProducerFactory(OutboxKafkaConfig kafkaConfig, OutboxConfig config) {
        this.config = kafkaConfig.producer();
        this.publishTimeout = config.publish().timeout();
    }

    /**
     * Produces the singleton {@link KafkaProducer} bean injected into
     * {@link KafkaOutboxEventPublisher}, configured from {@code quarkus.cursus.kafka.producer.*} with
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
        config.retries().ifPresent(retries -> props.put(ProducerConfig.RETRIES_CONFIG, retries));
        props.put(ProducerConfig.LINGER_MS_CONFIG, (int) config.linger().toMillis());
        props.put(ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, config.enableIdempotence());
        config.clientId().ifPresent(id -> props.put(ProducerConfig.CLIENT_ID_CONFIG, id));

        // Applied last, after every named property above, so a key set here can deliberately
        // override its named counterpart (e.g. a caller who really does want to pin `retries`
        // back down can do it through this map too) — see OutboxKafkaConfig.Producer.properties()'s
        // Javadoc.
        props.putAll(config.properties());

        // Bounds how long a single producer.send() call can block this thread (e.g. waiting on
        // cluster metadata for a not-yet-seen topic) to quarkus.cursus.publish.timeout — the same
        // budget OutboxProcessor uses for the whole batch. Left at the client default (60s) this
        // blocking call could by itself stall a polling cycle far longer than the configured
        // publish timeout, since it happens before any of OutboxProcessor's own future-based
        // timeout handling even starts.
        long maxBlockMillis = publishTimeout.toMillis();
        props.put(ProducerConfig.MAX_BLOCK_MS_CONFIG, maxBlockMillis);

        log.infof("Creating Kafka producer for outbox: bootstrapServers=%s, acks=%s, idempotence=%s, maxBlockMs=%s",
                config.bootstrapServers(), config.acks(), config.enableIdempotence(), maxBlockMillis);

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
        Duration closeTimeout = config.closeTimeout();
        log.infof("Closing outbox Kafka producer (flushing buffered records, timeout=%s)...",
                closeTimeout);
        try {
            producer.flush();
        } catch (Exception e) {
            log.warnf(e, "Failed to flush outbox Kafka producer during shutdown: %s", e.getMessage());
        }
        try {
            producer.close(closeTimeout);
            log.info("Outbox Kafka producer closed.");
        } catch (Exception e) {
            log.warnf(e, "Failed to close outbox Kafka producer cleanly: %s", e.getMessage());
        }
    }
}
