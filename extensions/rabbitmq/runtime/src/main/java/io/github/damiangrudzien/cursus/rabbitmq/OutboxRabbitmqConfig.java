package io.github.damiangrudzien.cursus.rabbitmq;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

import java.time.Duration;
import java.util.Optional;

/**
 * Configuration of the RabbitMQ publisher module ({@code quarkus.cursus.rabbitmq.*}), consumed by
 * {@link RabbitmqOutboxEventPublisher} and {@code RabbitmqConfirmingChannel}. Active only with
 * {@code quarkus.cursus.publisher.type=rabbitmq}.
 */
@ConfigMapping(prefix = "quarkus.cursus.rabbitmq")
@ConfigRoot(phase = ConfigPhase.RUN_TIME)
public interface OutboxRabbitmqConfig {

    /**
     * The broker, as an AMQP URI: {@code amqp://user:password@host:5672/vhost}, or
     * {@code amqps://...} for TLS (the server certificate is verified against the JVM's default
     * trust store, host name included). The virtual host is URL-encoded ({@code %2F} for {@code /}).
     * Default: {@code amqp://guest:guest@localhost:5672/%2F}
     */
    @WithDefault("amqp://guest:guest@localhost:5672/%2F")
    String uri();

    /**
     * Client-provided connection name, shown in the RabbitMQ management UI.
     * Default: {@code cursus-outbox}
     */
    @WithDefault("cursus-outbox")
    String connectionName();

    /**
     * The exchange every event is published to.
     * Default: {@code outbox}
     */
    @WithDefault("outbox")
    String exchange();

    /**
     * Whether the publisher declares {@link #exchange()} (durable, of {@link #exchangeType()})
     * when it opens its channel - idempotent if it already exists with the same type. Set to
     * {@code false} when the topology is managed elsewhere (definitions file, operator), or for
     * the default exchange ({@code ""}), which can't be declared.
     * Default: {@code true}
     */
    @WithDefault("true")
    boolean declareExchange();

    /**
     * Type of the declared exchange.
     * Default: {@code topic}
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
     * Prefix prepended to the event type to form the routing key - e.g. {@code shop.} turns
     * {@code OrderCreated} into {@code shop.OrderCreated}. Ignored when
     * {@link #useAggregateTypeAsRoutingKeyPrefix()} applies or a header override is in effect.
     */
    Optional<String> routingKeyPrefix();

    /**
     * Whether the routing key is {@code {aggregateType}.{eventType}} (e.g. {@code Order.OrderCreated})
     * for events that have an aggregate type.
     * Default: {@code false}
     */
    @WithDefault("false")
    boolean useAggregateTypeAsRoutingKeyPrefix();

    /**
     * Whether an event's {@code _outbox_routing_key} header overrides the routing key. Off by
     * default: event headers usually come from application data, and routing on them is a choice
     * to make explicitly.
     * Default: {@code false}
     */
    @WithDefault("false")
    boolean allowRoutingKeyOverrideHeader();

    /**
     * Publishes with the {@code mandatory} flag: a message no queue is bound for is returned by
     * the broker, and the attempt counts as failed (retried, eventually {@code DEAD}) instead of
     * the event being marked {@code PUBLISHED} while the message was dropped. Turn it off only if
     * unroutable events are acceptable.
     * Default: {@code true}
     */
    @WithDefault("true")
    boolean mandatory();

    /**
     * The {@code content-type} property of every message (the payload is sent as UTF-8 bytes).
     * Default: {@code application/json}
     */
    @WithDefault("application/json")
    String contentType();

    /**
     * How long closing the publisher at shutdown may wait for outstanding confirms before the
     * connection is closed anyway.
     * Default: {@code PT10S}
     */
    @WithDefault("PT10S")
    Duration closeTimeout();
}
