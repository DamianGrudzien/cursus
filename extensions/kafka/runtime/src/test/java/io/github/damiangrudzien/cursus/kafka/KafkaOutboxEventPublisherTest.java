package io.github.damiangrudzien.cursus.kafka;

import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.spi.OutboxPublishException;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.stream.StreamSupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Plain unit tests for {@link KafkaOutboxEventPublisher#resolveTopic}, the four-branch topic
 * resolution logic described in the class's Javadoc. Constructed with a {@code null}
 * {@link org.apache.kafka.clients.producer.KafkaProducer} on purpose — {@code resolveTopic} never
 * touches the producer field, so these tests never need a real broker connection, unlike
 * {@code publish()}/{@code publishAsync()}.
 */
class KafkaOutboxEventPublisherTest {

    private static KafkaOutboxEventPublisher publisherWith(Map<String, String> overrides) {
        SmallRyeConfigBuilder builder = new SmallRyeConfigBuilder()
                .withMapping(OutboxConfig.class)
                .withMapping(OutboxKafkaConfig.class);
        overrides.forEach(builder::withDefaultValue);
        SmallRyeConfig smallRyeConfig = builder.build();
        return new KafkaOutboxEventPublisher(null, smallRyeConfig.getConfigMapping(OutboxKafkaConfig.class),
                smallRyeConfig.getConfigMapping(OutboxConfig.class));
    }

    private static OutboxEvent.Builder baseEvent() {
        return OutboxEvent.builder()
                .id("1")
                .eventType("OrderCreated")
                .aggregateType("Order")
                .aggregateId("agg-1")
                .payload("{}");
    }

    @Test
    void givenHeaderOverridePresentAndAllowed_thenHeaderTopicWins() {
        KafkaOutboxEventPublisher publisher = publisherWith(
                Map.of("quarkus.cursus.kafka.allow-topic-override-header", "true"));
        OutboxEvent event = baseEvent()
                .headers(Map.of(KafkaOutboxEventPublisher.HEADER_TOPIC_OVERRIDE, "custom-topic"))
                .build();

        assertThat(publisher.resolveTopic(event)).isEqualTo("custom-topic");
    }

    @Test
    void givenHeaderOverridePresentButNotExplicitlyAllowed_thenHeaderIsIgnoredByDefault() {
        KafkaOutboxEventPublisher publisher = publisherWith(Map.of());
        OutboxEvent event = baseEvent()
                .headers(Map.of(KafkaOutboxEventPublisher.HEADER_TOPIC_OVERRIDE, "custom-topic"))
                .build();

        assertThat(publisher.resolveTopic(event)).isEqualTo("OrderCreated");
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
                Map.of("quarkus.cursus.kafka.allow-topic-override-header", "false"));
        OutboxEvent event = baseEvent()
                .headers(Map.of(KafkaOutboxEventPublisher.HEADER_TOPIC_OVERRIDE, "custom-topic"))
                .build();

        assertThat(publisher.resolveTopic(event)).isEqualTo("OrderCreated");
    }

    @Test
    void givenUseAggregateTypeAsTopicPrefixAndAggregateTypePresent_thenTopicIsAggregateTypeDotEventType() {
        KafkaOutboxEventPublisher publisher = publisherWith(
                Map.of("quarkus.cursus.kafka.use-aggregate-type-as-topic-prefix", "true"));
        OutboxEvent event = baseEvent().headers(Map.of()).build();

        assertThat(publisher.resolveTopic(event)).isEqualTo("Order.OrderCreated");
    }

    @Test
    void givenHeaderOverrideAndUseAggregateTypeBothApply_thenHeaderOverrideTakesPrecedence() {
        KafkaOutboxEventPublisher publisher = publisherWith(Map.of(
                "quarkus.cursus.kafka.allow-topic-override-header", "true",
                "quarkus.cursus.kafka.use-aggregate-type-as-topic-prefix", "true"));
        OutboxEvent event = baseEvent()
                .headers(Map.of(KafkaOutboxEventPublisher.HEADER_TOPIC_OVERRIDE, "custom-topic"))
                .build();

        assertThat(publisher.resolveTopic(event)).isEqualTo("custom-topic");
    }

    @Test
    void givenUseAggregateTypeAsTopicPrefixButAggregateTypeBlank_thenFallsThroughToTopicPrefixPlusEventType() {
        KafkaOutboxEventPublisher publisher = publisherWith(Map.of(
                "quarkus.cursus.kafka.use-aggregate-type-as-topic-prefix", "true",
                "quarkus.cursus.kafka.topic-prefix", "myapp."));
        OutboxEvent event = baseEvent().aggregateType("").headers(Map.of()).build();

        assertThat(publisher.resolveTopic(event)).isEqualTo("myapp.OrderCreated");
    }

    @Test
    void givenTopicPrefixConfigured_thenTopicIsPrefixPlusEventType() {
        KafkaOutboxEventPublisher publisher = publisherWith(
                Map.of("quarkus.cursus.kafka.topic-prefix", "myapp."));
        OutboxEvent event = baseEvent().headers(Map.of()).build();

        assertThat(publisher.resolveTopic(event)).isEqualTo("myapp.OrderCreated");
    }

    @Test
    void givenEventTypeBlank_thenTopicResolutionFails() {
        KafkaOutboxEventPublisher publisher = publisherWith(
                Map.of("quarkus.cursus.kafka.topic-prefix", "myapp."));
        OutboxEvent event = baseEvent().eventType("").headers(Map.of()).build();

        assertThatThrownBy(() -> publisher.resolveTopic(event))
                .isInstanceOf(OutboxPublishException.class)
                .hasMessageContaining("no eventType");
    }

    @Test
    void givenLegalTopicName_whenValidating_thenNoExceptionThrown() {
        KafkaOutboxEventPublisher publisher = publisherWith(Map.of());
        OutboxEvent event = baseEvent().build();

        publisher.validateTopicName("Order.OrderCreated-v1_2", event);
    }

    @Test
    void givenTopicNameWithIllegalCharacters_whenValidating_thenOutboxPublishExceptionThrown() {
        KafkaOutboxEventPublisher publisher = publisherWith(Map.of());
        OutboxEvent event = baseEvent().build();

        assertThatThrownBy(() -> publisher.validateTopicName("Order Created!", event))
                .isInstanceOf(OutboxPublishException.class);
    }

    @Test
    void givenNullTopicName_whenValidating_thenOutboxPublishExceptionThrown() {
        KafkaOutboxEventPublisher publisher = publisherWith(Map.of());
        OutboxEvent event = baseEvent().build();

        assertThatThrownBy(() -> publisher.validateTopicName(null, event))
                .isInstanceOf(OutboxPublishException.class);
    }

    @Test
    void givenHeaderOverrideAllowedWithIllegalTopicName_whenResolvingViaGetProducerRecordPath_thenValidationRejectsIt() {
        // resolveTopic() itself doesn't validate — validateTopicName() is a separate step
        // toProducerRecord() applies afterward — so a header override can still resolve to an
        // illegal topic name; this confirms resolveTopic() alone lets it through, and validation
        // is what's responsible for catching it.
        KafkaOutboxEventPublisher publisher = publisherWith(
                Map.of("quarkus.cursus.kafka.allow-topic-override-header", "true"));
        OutboxEvent event = baseEvent()
                .headers(Map.of(KafkaOutboxEventPublisher.HEADER_TOPIC_OVERRIDE, "not a valid topic!"))
                .build();

        String resolved = publisher.resolveTopic(event);
        assertThat(resolved).isEqualTo("not a valid topic!");
        assertThatThrownBy(() -> publisher.validateTopicName(resolved, event))
                .isInstanceOf(OutboxPublishException.class);
    }

    @Test
    void givenEventHeadersNamedLikeStandardOrControlHeaders_thenOnlyTheLibraryValuesAreSent() {
        // e.g. an application copying incoming request headers into the event
        OutboxEvent event = baseEvent().headers(Map.of(
                "correlation-id", "c-1",
                KafkaOutboxEventPublisher.HEADER_EVENT_ID, "spoofed-id",
                KafkaOutboxEventPublisher.HEADER_EVENT_TYPE, "Spoofed",
                KafkaOutboxEventPublisher.HEADER_TOPIC_OVERRIDE, "other-topic",
                "_outbox_routing_key", "other.key")).build();

        RecordHeaders headers = publisherWith(Map.of()).buildHeaders(event);

        assertThat(values(headers, KafkaOutboxEventPublisher.HEADER_EVENT_ID)).containsExactly("1");
        assertThat(values(headers, KafkaOutboxEventPublisher.HEADER_EVENT_TYPE)).containsExactly("OrderCreated");
        assertThat(values(headers, "correlation-id")).containsExactly("c-1");
        assertThat(values(headers, KafkaOutboxEventPublisher.HEADER_TOPIC_OVERRIDE)).isEmpty();
        assertThat(values(headers, "_outbox_routing_key")).isEmpty();
    }

    private static List<String> values(RecordHeaders headers, String key) {
        return StreamSupport.stream(headers.headers(key).spliterator(), false)
                .map(Header::value)
                .map(value -> new String(value, StandardCharsets.UTF_8))
                .toList();
    }
}
