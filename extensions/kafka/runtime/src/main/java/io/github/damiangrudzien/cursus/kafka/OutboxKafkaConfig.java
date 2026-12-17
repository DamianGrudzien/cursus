package io.github.damiangrudzien.cursus.kafka;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;

/**
 * Configuration of the Kafka publisher.
 */
@ConfigMapping(prefix = "quarkus.cursus.kafka")
@ConfigRoot(phase = ConfigPhase.RUN_TIME)
public interface OutboxKafkaConfig {
    /**
     * Prefix of the topic name: with {@code myapp.}, event type {@code OrderCreated} goes to
     * {@code myapp.OrderCreated}. Without one, the topic is the event type.
     */
    Optional<String> topicPrefix();

    /**
     * Whether the topic is {@code aggregateType.eventType}, e.g. {@code Order.OrderCreated}. Takes
     * precedence over {@code quarkus.cursus.kafka.topic-prefix}.
     */
    @WithDefault("false")
    boolean useAggregateTypeAsTopicPrefix();

    /**
     * Whether the {@code _outbox_topic} event header overrides the topic. Off by default: headers
     * often come from data the application only partly controls, which must not be able to redirect
     * a message to an arbitrary topic.
     */
    @WithDefault("false")
    boolean allowTopicOverrideHeader();

    /**
     * Kafka producer client configuration.
     */
    Producer producer();

    interface Producer {
        /**
         * The brokers. Defaults to {@code kafka.bootstrap.servers}, so that Kafka Dev Services is
         * picked up without configuration.
         */
        @WithDefault("${kafka.bootstrap.servers:localhost:9092}")
        String bootstrapServers();

        /**
         * Producer {@code acks}: how many replicas must have a record before it counts as
         * published. Anything below {@code all} can lose an event when a partition leader fails,
         * and needs {@code quarkus.cursus.kafka.producer.enable-idempotence=false}.
         */
        @WithDefault("all")
        String acks();

        /**
         * Producer {@code retries}. Unset keeps Kafka's default, retrying until
         * {@code delivery.timeout.ms}, which rides out a brief broker hiccup instead of failing the event.
         * {@code 0} needs {@code quarkus.cursus.kafka.producer.enable-idempotence=false}.
         */
        Optional<Integer> retries();

        /**
         * Producer {@code linger.ms}: how long records wait to be sent together in one request.
         * {@code 0} sends them one by one, which costs throughput and latency under load.
         */
        @WithDefault("PT0.005S")
        Duration linger();

        /**
         * Producer {@code enable.idempotence}: retries can't duplicate or reorder records within a
         * partition. Turning it off also needs
         * {@code quarkus.cursus.kafka.producer.properties.max.in.flight.requests.per.connection=1} to
         * keep an aggregate's order.
         */
        @WithDefault("true")
        boolean enableIdempotence();

        /**
         * Producer {@code client.id}.
         */
        Optional<String> clientId();

        /**
         * How long shutdown waits for buffered records to be acknowledged before dropping them.
         */
        @WithDefault("PT30S")
        Duration closeTimeout();

        /**
         * Additional producer properties, e.g. {@code security.protocol}. They override the named
         * ones above. {@code max.block.ms} is always {@code quarkus.cursus.publish.timeout}: it bounds
         * how long a send blocks the polling thread.
         * <pre>
         * quarkus.cursus.kafka.producer.properties.security.protocol=SASL_SSL
         * quarkus.cursus.kafka.producer.properties.sasl.jaas.config=...
         * </pre>
         */
        Map<String, String> properties();
    }
}
