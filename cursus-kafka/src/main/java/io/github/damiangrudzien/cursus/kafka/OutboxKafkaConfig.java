package io.github.damiangrudzien.cursus.kafka;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import io.smallrye.config.WithName;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;

/**
 * Configuration of the Kafka publisher ({@code quarkus.cursus.kafka.*}): topic resolution for
 * {@link KafkaOutboxEventPublisher} and the producer {@code KafkaProducerFactory} creates.
 * The publish timeout shared with the processor is {@code quarkus.cursus.publish.timeout}
 * ({@code OutboxConfig}).
 */
@ConfigMapping(prefix = "quarkus.cursus.kafka")
@ConfigRoot(phase = ConfigPhase.RUN_TIME)
public interface OutboxKafkaConfig {
    /**
     * Optional prefix applied to all Kafka topic names.
     * E.g. with prefix {@code myapp.} and eventType {@code OrderCreated}
     * the topic becomes {@code myapp.OrderCreated}.
     * <p>
     * Only used as the third step of {@code KafkaOutboxEventPublisher.resolveTopic}'s
     * resolution order — after the {@code _outbox_topic} header override and
     * {@link #useAggregateTypeAsTopicPrefix()} — and only when {@code eventType} is present.
     * <p>
     * Unset (not an empty-string default): SmallRye Config's built-in {@code String}
     * converter treats an empty value as absent, so a required {@code String} property
     * with {@code @WithDefault("")} fails eager {@code @ConfigMapping} validation.
     */
    @WithName("topic-prefix")
    Optional<String> topicPrefix();

    /**
     * Fallback topic used by {@code KafkaOutboxEventPublisher.resolveTopic} when none of the
     * higher-priority resolution steps (header override, {@link
     * #useAggregateTypeAsTopicPrefix()}, {@link #topicPrefix()} + {@code eventType}) apply —
     * in practice, only when {@code eventType} is blank.
     * Default: {@code outbox-events}
     */
    @WithDefault("outbox-events")
    @WithName("default-topic")
    String defaultTopic();

    /**
     * Whether to route to {@code aggregateType.eventType} as the topic name (e.g.
     * {@code Order.OrderCreated}) when {@code aggregateType} is present. Checked by
     * {@code KafkaOutboxEventPublisher.resolveTopic} before {@link #topicPrefix()}, so it
     * takes precedence over it when both would otherwise apply.
     * Default: {@code false}
     */
    @WithDefault("false")
    @WithName("use-aggregate-type-as-topic-prefix")
    boolean useAggregateTypeAsTopicPrefix();

    /**
     * Whether the {@code _outbox_topic} event header is honored to override the
     * destination topic.
     * <p>
     * Defaults to {@code false}: {@code OutboxEvent.headers} usually ends up populated
     * (directly or indirectly) from data the application only partially controls, and a
     * header-driven topic override is a way for that data to redirect a message to an
     * arbitrary Kafka topic — the safe default is to require an explicit opt-in. Whatever
     * topic a header override resolves to is still validated against Kafka's legal topic-name
     * charset before every send (see {@code KafkaOutboxEventPublisher.resolveTopic}), but that
     * charset check alone doesn't stop a legal-looking topic name from being the wrong one.
     * Default: {@code false}
     */
    @WithDefault("false")
    @WithName("allow-topic-override-header")
    boolean allowTopicOverrideHeader();

    /**
     * Kafka producer client configuration.
     */
    Producer producer();

    interface Producer {
        /**
         * Defaults to Quarkus's standard {@code kafka.bootstrap.servers}, so the broker Kafka
         * Dev Services starts in dev and test mode (which publishes its address under that
         * key) is picked up without extra configuration; {@code localhost:9092} if that isn't
         * set either.
         * Default: {@code ${kafka.bootstrap.servers:localhost:9092}}
         */
        @WithDefault("${kafka.bootstrap.servers:localhost:9092}")
        @WithName("bootstrap-servers")
        String bootstrapServers();

        /**
         * Default: {@code all}
         */
        @WithDefault("all")
        String acks();

        /**
         * Kafka producer {@code retries}. Unset by default — deliberately not defaulted to a
         * small number: Kafka's own client default is {@code Integer.MAX_VALUE}, relying on
         * {@code delivery.timeout.ms} (2 minutes by default) to bound total retry time
         * instead. A small explicit {@code retries} value (this property used to default to
         * {@code 3}) makes a brief broker/leader hiccup exhaust retries and fail fast — the
         * event then goes {@code FAILED} and waits for the next backoff-scheduled retry cycle
         * instead of the producer itself riding out the blip within its send window.
         */
        @WithName("retries")
        Optional<Integer> retries();

        /**
         * Kafka producer {@code linger.ms}: how long the producer waits to batch records bound
         * for the same partition into one request. Chains of consecutive events of many
         * aggregates are sent in rounds, and lingering batches each round's sends across
         * aggregates — the stress runs measured {@code 0} as clearly worse (hot-aggregates p50
         * 468 ms vs 16 ms).
         * Default: {@code PT0.005S} (5 ms)
         */
        @WithDefault("PT0.005S")
        Duration linger();

        /**
         * Default: {@code true}
         */
        @WithDefault("true")
        @WithName("enable-idempotence")
        boolean enableIdempotence();

        /**
         * Optional Kafka producer {@code client.id}. Unset by default.
         */
        @WithName("client-id")
        Optional<String> clientId();

        /**
         * How long shutdown waits for in-flight/buffered records to be acknowledged
         * before the producer is force-closed and the remaining records are dropped.
         * Default: {@code PT30S}
         */
        @WithDefault("PT30S")
        @WithName("close-timeout")
        Duration closeTimeout();

        /**
         * Arbitrary additional Kafka producer properties, applied after every named property
         * above (so a key set here overrides its named counterpart) — for anything not
         * already covered, e.g. {@code security.protocol}, {@code sasl.jaas.config},
         * {@code ssl.truststore.location}, or {@code compression.type}. Empty by default.
         * <p>
         * Example:
         * <pre>
         * quarkus.cursus.kafka.producer.properties.security.protocol=SASL_SSL
         * quarkus.cursus.kafka.producer.properties.sasl.jaas.config=...
         * </pre>
         */
        Map<String, String> properties();
    }
}
