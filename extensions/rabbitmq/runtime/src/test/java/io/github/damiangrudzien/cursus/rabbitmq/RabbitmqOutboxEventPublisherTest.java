package io.github.damiangrudzien.cursus.rabbitmq;

import com.rabbitmq.client.AMQP;
import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.spi.OutboxPublishException;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Routing-key resolution and message properties, without a broker (the channel is {@code null};
 * neither method touches it) - see RabbitmqConfirmingChannelIT for the broker side.
 */
class RabbitmqOutboxEventPublisherTest {

    private static RabbitmqOutboxEventPublisher publisherWith(Map<String, String> overrides) {
        SmallRyeConfigBuilder builder = new SmallRyeConfigBuilder()
                .withMapping(OutboxConfig.class)
                .withMapping(OutboxRabbitmqConfig.class);
        overrides.forEach(builder::withDefaultValue);
        SmallRyeConfig config = builder.build();
        return new RabbitmqOutboxEventPublisher(null, config.getConfigMapping(OutboxRabbitmqConfig.class),
                config.getConfigMapping(OutboxConfig.class));
    }

    private static OutboxEvent.Builder event() {
        return OutboxEvent.builder().id("e-1").eventType("OrderCreated").aggregateType("Order")
                .aggregateId("order-1").payload("{}");
    }

    @Test
    void givenNoRoutingConfig_thenTheRoutingKeyIsTheEventType() {
        assertThat(publisherWith(Map.of()).resolveRoutingKey(event().build())).isEqualTo("OrderCreated");
    }

    @Test
    void givenARoutingKeyPrefix_thenItIsPrepended() {
        assertThat(publisherWith(Map.of("quarkus.cursus.rabbitmq.routing-key-prefix", "shop."))
                .resolveRoutingKey(event().build())).isEqualTo("shop.OrderCreated");
    }

    @Test
    void givenAggregateTypePrefixing_thenTheRoutingKeyIsAggregateTypeDotEventType() {
        assertThat(publisherWith(Map.of("quarkus.cursus.rabbitmq.use-aggregate-type-as-routing-key-prefix", "true",
                "quarkus.cursus.rabbitmq.routing-key-prefix", "ignored."))
                .resolveRoutingKey(event().build())).isEqualTo("Order.OrderCreated");
    }

    @Test
    void givenTheOverrideHeader_thenItWinsOnlyWhenAllowed() {
        OutboxEvent withHeader = event().headers(Map.of(RabbitmqOutboxEventPublisher.HEADER_ROUTING_KEY_OVERRIDE, "custom.key")).build();

        assertThat(publisherWith(Map.of()).resolveRoutingKey(withHeader)).isEqualTo("OrderCreated");
        assertThat(publisherWith(Map.of("quarkus.cursus.rabbitmq.allow-routing-key-override-header", "true"))
                .resolveRoutingKey(withHeader)).isEqualTo("custom.key");
    }

    @Test
    void givenNoEventTypeOrATooLongKey_thenResolutionFails() {
        assertThatThrownBy(() -> publisherWith(Map.of()).resolveRoutingKey(event().eventType(" ").build()))
                .isInstanceOf(OutboxPublishException.class).hasMessageContaining("no eventType");
        assertThatThrownBy(() -> publisherWith(Map.of()).resolveRoutingKey(event().eventType("x".repeat(256)).build()))
                .isInstanceOf(OutboxPublishException.class).hasMessageContaining("255 bytes");
    }

    @Test
    void givenAnEvent_thenThePropertiesCarryItsIdsTypesAndHeadersButNotTheOverride() {
        OutboxEvent outboxEvent = event().headers(Map.of("correlation-id", "c-1",
                RabbitmqOutboxEventPublisher.HEADER_ROUTING_KEY_OVERRIDE, "custom.key")).build();

        AMQP.BasicProperties properties = publisherWith(Map.of()).properties(outboxEvent);

        assertThat(properties.getMessageId()).isEqualTo("e-1");
        assertThat(properties.getType()).isEqualTo("OrderCreated");
        assertThat(properties.getDeliveryMode()).isEqualTo(2);
        assertThat(properties.getContentType()).isEqualTo("application/json");
        assertThat(properties.getTimestamp()).isNotNull();
        assertThat(properties.getHeaders())
                .containsEntry("correlation-id", "c-1")
                .containsEntry(RabbitmqOutboxEventPublisher.HEADER_EVENT_ID, "e-1")
                .containsEntry(RabbitmqOutboxEventPublisher.HEADER_EVENT_TYPE, "OrderCreated")
                .containsEntry(RabbitmqOutboxEventPublisher.HEADER_AGGREGATE_TYPE, "Order")
                .containsEntry(RabbitmqOutboxEventPublisher.HEADER_AGGREGATE_ID, "order-1")
                .doesNotContainKey(RabbitmqOutboxEventPublisher.HEADER_ROUTING_KEY_OVERRIDE);
    }

    @Test
    void givenEventHeadersNamedLikeStandardOrControlHeaders_thenOnlyTheLibraryValuesAreSent() {
        OutboxEvent outboxEvent = event().headers(Map.of(
                RabbitmqOutboxEventPublisher.HEADER_EVENT_ID, "spoofed-id",
                RabbitmqOutboxEventPublisher.HEADER_AGGREGATE_ID, "spoofed-aggregate",
                "_outbox_topic", "other-topic")).build();

        AMQP.BasicProperties properties = publisherWith(Map.of()).properties(outboxEvent);

        assertThat(properties.getHeaders())
                .containsEntry(RabbitmqOutboxEventPublisher.HEADER_EVENT_ID, "e-1")
                .containsEntry(RabbitmqOutboxEventPublisher.HEADER_AGGREGATE_ID, "order-1")
                .doesNotContainKey("_outbox_topic");
    }
}
