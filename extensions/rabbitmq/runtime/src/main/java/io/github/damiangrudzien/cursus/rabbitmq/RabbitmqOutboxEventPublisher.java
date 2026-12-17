package io.github.damiangrudzien.cursus.rabbitmq;

import com.rabbitmq.client.AMQP;
import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.core.internal.OutboxHeaderNames;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.spi.OutboxEventPublisher;
import io.github.damiangrudzien.cursus.core.spi.OutboxPublishException;
import io.github.damiangrudzien.cursus.rabbitmq.internal.RabbitmqConfirmingChannel;
import io.quarkus.arc.properties.IfBuildProperty;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Date;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

/**
 * {@link OutboxEventPublisher} for RabbitMQ. Every event is one persistent message on the configured
 * exchange, and an attempt succeeds only once the broker confirmed it.
 * <p>
 * The routing key is, in this order:
 * <ol>
 *   <li>the {@code _outbox_routing_key} event header, with
 *       {@code quarkus.cursus.rabbitmq.allow-routing-key-override-header};</li>
 *   <li>{@code {aggregateType}.{eventType}}, with
 *       {@code quarkus.cursus.rabbitmq.use-aggregate-type-as-routing-key-prefix};</li>
 *   <li>{@code quarkus.cursus.rabbitmq.routing-key-prefix} + {@code eventType}.</li>
 * </ol>
 * <p>
 * An aggregate's events enter a queue in order, as each waits for the previous one's confirm. They
 * stay in order for a consumer only if all of them go to one queue with a single active consumer
 * (e.g. {@code x-single-active-consumer}).
 */
@ApplicationScoped
@IfBuildProperty(name = "quarkus.cursus.publisher.type", stringValue = "rabbitmq")
public class RabbitmqOutboxEventPublisher implements OutboxEventPublisher {

    private static final Logger log = Logger.getLogger(RabbitmqOutboxEventPublisher.class);

    /** Overrides the routing key, honored only with {@code quarkus.cursus.rabbitmq.allow-routing-key-override-header}. */
    public static final String HEADER_ROUTING_KEY_OVERRIDE = "_outbox_routing_key";

    /** Standard header: the event id, which consumers deduplicate on (also the {@code message-id} property). */
    public static final String HEADER_EVENT_ID = OutboxHeaderNames.EVENT_ID;

    /** Standard header: the event type (also the {@code type} property). */
    public static final String HEADER_EVENT_TYPE = OutboxHeaderNames.EVENT_TYPE;

    /** Standard header: the aggregate type. */
    public static final String HEADER_AGGREGATE_TYPE = OutboxHeaderNames.AGGREGATE_TYPE;

    /** Standard header: the aggregate id (Kafka uses it as the record key; AMQP has none). */
    public static final String HEADER_AGGREGATE_ID = OutboxHeaderNames.AGGREGATE_ID;

    private static final int MAX_ROUTING_KEY_BYTES = 255;
    private static final int PERSISTENT = 2;

    private final RabbitmqConfirmingChannel channel;
    private final OutboxRabbitmqConfig config;
    private final Duration publishTimeout;

    // Package-private: the bean's dependencies are not API (CDI needs no public constructor).
    @Inject
    RabbitmqOutboxEventPublisher(RabbitmqConfirmingChannel channel, OutboxRabbitmqConfig config,
                                 OutboxConfig outboxConfig) {
        this.channel = channel;
        this.config = config;
        this.publishTimeout = outboxConfig.publish().timeout();
    }

    @Override
    public CompletableFuture<Void> publishAsync(OutboxEvent event) {
        try {
            String routingKey = resolveRoutingKey(event);
            log.debugf("Publishing outbox event to RabbitMQ: exchange=%s, routingKey=%s, eventId=%s",
                    config.exchange(), routingKey, event.getId());
            return channel.publish(event.getId(), config.exchange(), routingKey, config.mandatory(),
                    properties(event), body(event));
        } catch (OutboxPublishException e) {
            return CompletableFuture.failedFuture(e);
        }
    }

    @Override
    public void publish(OutboxEvent event) {
        try {
            publishAsync(event).get(publishTimeout.toNanos(), TimeUnit.NANOSECONDS);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new OutboxPublishException("RabbitMQ publish interrupted for event: " + event.getId(), e);
        } catch (ExecutionException e) {
            throw e.getCause() instanceof OutboxPublishException publish
                    ? publish
                    : new OutboxPublishException("RabbitMQ publish failed for event: " + event.getId(), e.getCause());
        } catch (TimeoutException e) {
            throw new OutboxPublishException("RabbitMQ confirm timed out for event: " + event.getId(), e);
        }
    }

    // Package-private for RabbitmqOutboxEventPublisherTest.
    String resolveRoutingKey(OutboxEvent event) {
        String routingKey = routingKey(event);
        if (routingKey.getBytes(StandardCharsets.UTF_8).length > MAX_ROUTING_KEY_BYTES) {
            throw new OutboxPublishException("Routing key of event " + event.getId() + " is longer than "
                    + MAX_ROUTING_KEY_BYTES + " bytes: [" + routingKey + "]");
        }
        return routingKey;
    }

    private String routingKey(OutboxEvent event) {
        if (config.allowRoutingKeyOverrideHeader()) {
            String header = event.getHeaders().get(HEADER_ROUTING_KEY_OVERRIDE);
            if (header != null && !header.isBlank()) {
                return header;
            }
        }
        if (config.useAggregateTypeAsRoutingKeyPrefix()
                && event.getAggregateType() != null && !event.getAggregateType().isBlank()) {
            return event.getAggregateType() + "." + event.getEventType();
        }
        if (event.getEventType() == null || event.getEventType().isBlank()) {
            throw new OutboxPublishException("Cannot resolve a RabbitMQ routing key for event " + event.getId()
                    + ": it has no eventType");
        }
        return config.routingKeyPrefix().orElse("") + event.getEventType();
    }

    // Package-private for RabbitmqOutboxEventPublisherTest.
    AMQP.BasicProperties properties(OutboxEvent event) {
        // The event's own headers, except control and standard headers (see OutboxHeaderNames).
        Map<String, Object> headers = new HashMap<>();
        event.getHeaders().forEach((key, value) -> {
            if (!OutboxHeaderNames.isReserved(key) && value != null) {
                headers.put(key, value);
            }
        });
        headers.put(HEADER_EVENT_ID, event.getId());
        headers.put(HEADER_EVENT_TYPE, event.getEventType());
        if (event.getAggregateType() != null) {
            headers.put(HEADER_AGGREGATE_TYPE, event.getAggregateType());
        }
        if (event.getAggregateId() != null) {
            headers.put(HEADER_AGGREGATE_ID, event.getAggregateId());
        }
        return new AMQP.BasicProperties.Builder()
                .messageId(event.getId())
                .type(event.getEventType())
                .timestamp(event.getCreatedAt() != null ? Date.from(event.getCreatedAt()) : null)
                .contentType(config.contentType())
                .contentEncoding(StandardCharsets.UTF_8.name())
                .deliveryMode(PERSISTENT)
                .headers(headers)
                .build();
    }

    private static byte[] body(OutboxEvent event) {
        return event.getPayload() == null ? new byte[0] : event.getPayload().getBytes(StandardCharsets.UTF_8);
    }
}
