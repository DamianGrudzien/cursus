package io.github.damiangrudzien.outbox.kafka;

import io.github.damiangrudzien.outbox.core.config.OutboxConfig;
import io.github.damiangrudzien.outbox.core.model.OutboxEvent;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import org.junit.jupiter.api.Test;

import java.util.Map;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Plain unit tests for {@link KafkaOutboxEventPublisher#resolveTopic}, the four-branch topic
 * resolution logic described in the class's Javadoc. Constructed with a {@code null}
 * {@link org.apache.kafka.clients.producer.KafkaProducer} on purpose — {@code resolveTopic} never
 * touches the producer field, so these tests never need a real broker connection, unlike
 * {@code publish()}/{@code publishAsync()}.
 */
class KafkaOutboxEventPublisherTest {

    private static KafkaOutboxEventPublisher publisherWith(Map<String, String> overrides) {
        SmallRyeConfigBuilder builder = new SmallRyeConfigBuilder().withMapping(OutboxConfig.class);
        overrides.forEach(builder::withDefaultValue);
        SmallRyeConfig smallRyeConfig = builder.build();
        OutboxConfig config = smallRyeConfig.getConfigMapping(OutboxConfig.class);
        return new KafkaOutboxEventPublisher(null, config);
    }

    private static OutboxEvent.OutboxEventBuilder baseEvent() {
        return OutboxEvent.builder()
                .id("1")
                .eventType("OrderCreated")
                .aggregateType("Order")
                .aggregateId("agg-1")
                .payload("{}");
    }

    @Test
    void givenHeaderOverridePresentAndAllowed_thenHeaderTopicWins() {
        KafkaOutboxEventPublisher publisher = publisherWith(Map.of());
        OutboxEvent event = baseEvent()
                .headers(Map.of(KafkaOutboxEventPublisher.HEADER_TOPIC_OVERRIDE, "custom-topic"))
                .build();

        assertThat(publisher.resolveTopic(event)).isEqualTo("custom-topic");
    }

    @Test
    void givenHeaderOverridePresentButBlank_thenFallsThroughToNextRule() {
        KafkaOutboxEventPublisher publisher = publisherWith(Map.of());
        OutboxEvent event = baseEvent()
                .headers(Map.of(KafkaOutboxEventPublisher.HEADER_TOPIC_OVERRIDE, "   "))
                .build();

        assertThat(publisher.resolveTopic(event)).isEqualTo("OrderCreated");
    }

    @Test
    void givenHeaderOverridePresentButDisabledByConfig_thenHeaderIsIgnored() {
        KafkaOutboxEventPublisher publisher = publisherWith(
                Map.of("outbox.kafka.allow-topic-override-header", "false"));
        OutboxEvent event = baseEvent()
                .headers(Map.of(KafkaOutboxEventPublisher.HEADER_TOPIC_OVERRIDE, "custom-topic"))
                .build();

        assertThat(publisher.resolveTopic(event)).isEqualTo("OrderCreated");
    }

    @Test
    void givenUseAggregateTypeAsTopicPrefixAndAggregateTypePresent_thenTopicIsAggregateTypeDotEventType() {
        KafkaOutboxEventPublisher publisher = publisherWith(
                Map.of("outbox.kafka.use-aggregate-type-as-topic-prefix", "true"));
        OutboxEvent event = baseEvent().headers(Map.of()).build();

        assertThat(publisher.resolveTopic(event)).isEqualTo("Order.OrderCreated");
    }

    @Test
    void givenHeaderOverrideAndUseAggregateTypeBothApply_thenHeaderOverrideTakesPrecedence() {
        KafkaOutboxEventPublisher publisher = publisherWith(
                Map.of("outbox.kafka.use-aggregate-type-as-topic-prefix", "true"));
        OutboxEvent event = baseEvent()
                .headers(Map.of(KafkaOutboxEventPublisher.HEADER_TOPIC_OVERRIDE, "custom-topic"))
                .build();

        assertThat(publisher.resolveTopic(event)).isEqualTo("custom-topic");
    }

    @Test
    void givenUseAggregateTypeAsTopicPrefixButAggregateTypeBlank_thenFallsThroughToTopicPrefixPlusEventType() {
        KafkaOutboxEventPublisher publisher = publisherWith(Map.of(
                "outbox.kafka.use-aggregate-type-as-topic-prefix", "true",
                "outbox.kafka.topic-prefix", "myapp."));
        OutboxEvent event = baseEvent().aggregateType("").headers(Map.of()).build();

        assertThat(publisher.resolveTopic(event)).isEqualTo("myapp.OrderCreated");
    }

    @Test
    void givenTopicPrefixConfigured_thenTopicIsPrefixPlusEventType() {
        KafkaOutboxEventPublisher publisher = publisherWith(
                Map.of("outbox.kafka.topic-prefix", "myapp."));
        OutboxEvent event = baseEvent().headers(Map.of()).build();

        assertThat(publisher.resolveTopic(event)).isEqualTo("myapp.OrderCreated");
    }

    @Test
    void givenEventTypeBlank_thenDefaultTopicIsUsed() {
        KafkaOutboxEventPublisher publisher = publisherWith(
                Map.of("outbox.kafka.default-topic", "fallback-topic"));
        OutboxEvent event = baseEvent().eventType("").headers(Map.of()).build();

        assertThat(publisher.resolveTopic(event)).isEqualTo("fallback-topic");
    }
}
