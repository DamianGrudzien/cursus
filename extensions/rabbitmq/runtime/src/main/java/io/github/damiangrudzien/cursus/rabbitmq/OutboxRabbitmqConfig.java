package io.github.damiangrudzien.cursus.rabbitmq;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

import java.time.Duration;
import java.util.Optional;

/**
 * Configuration of the RabbitMQ publisher, active with {@code quarkus.cursus.publisher.type=rabbitmq}.
 */
@ConfigMapping(prefix = "quarkus.cursus.rabbitmq")
@ConfigRoot(phase = ConfigPhase.RUN_TIME)
public interface OutboxRabbitmqConfig {

    /**
     * The broker: {@code amqp://user:password@host:5672/vhost}, or {@code amqps://...} for TLS, with
     * the server certificate verified against the JVM's trust store. The virtual host is URL-encoded.
     */
    @WithDefault("amqp://guest:guest@localhost:5672/%2F")
    String uri();

    /**
     * Client-provided connection name, shown in the RabbitMQ management UI.
     */
    @WithDefault("cursus-outbox")
    String connectionName();

    /**
     * The exchange every event is published to.
     */
    @WithDefault("outbox")
    String exchange();

    /**
     * Whether the publisher declares the exchange, durable. Turn it off when the topology is managed
     * elsewhere, or for the default exchange ({@code ""}), which can't be declared.
     */
    @WithDefault("true")
    boolean declareExchange();

    /**
     * Type of the declared exchange.
     */
    @WithDefault("topic")
    ExchangeType exchangeType();

    /** The exchange types RabbitMQ has built in, for {@link #exchangeType()}. */
    enum ExchangeType {
        /** Routes by a routing-key pattern ({@code shop.*}, {@code #.created}). */
        TOPIC,
        /** Routes by exact routing key. */
        DIRECT,
        /** Routes to every bound queue, ignoring the routing key. */
        FANOUT,
        /** Routes by message headers instead of the routing key. */
        HEADERS
    }

    /**
     * Prefix of the routing key: with {@code shop.}, event type {@code OrderCreated} is routed as
     * {@code shop.OrderCreated}.
     */
    Optional<String> routingKeyPrefix();

    /**
     * Whether the routing key is {@code aggregateType.eventType}, e.g. {@code Order.OrderCreated}.
     * Takes precedence over {@code quarkus.cursus.rabbitmq.routing-key-prefix}.
     */
    @WithDefault("false")
    boolean useAggregateTypeAsRoutingKeyPrefix();

    /**
     * Whether the {@code _outbox_routing_key} event header overrides the routing key. Off by
     * default: headers often come from data the application only partly controls.
     */
    @WithDefault("false")
    boolean allowRoutingKeyOverrideHeader();

    /**
     * Publishes with the {@code mandatory} flag: an unroutable message fails the attempt, instead of
     * the event counting as published while the broker dropped it.
     */
    @WithDefault("true")
    boolean mandatory();

    /**
     * The {@code content-type} of every message.
     */
    @WithDefault("application/json")
    String contentType();

    /**
     * How long shutdown waits for outstanding confirms before closing the connection anyway.
     */
    @WithDefault("PT10S")
    Duration closeTimeout();
}
