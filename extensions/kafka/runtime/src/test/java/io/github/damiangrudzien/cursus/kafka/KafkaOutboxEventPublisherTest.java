package io.github.damiangrudzien.cursus.kafka;

import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.spi.OutboxPublishException;
import io.smallrye.config.SmallRyeConfig;
import io.smallrye.config.SmallRyeConfigBuilder;
import org.apache.kafka.clients.producer.MockProducer;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;
import org.apache.kafka.common.serialization.StringSerializer;
import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.stream.StreamSupport;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * Topic resolution, headers and the mapping of send failures, against a {@code MockProducer}
 * (or {@code null} where the producer is never reached).
 */
class KafkaOutboxEventPublisherTest {

    private static KafkaOutboxEventPublisher publisherWith(Map<String, String> overrides) {
        return publisherWith(overrides, null);
    }

    private static KafkaOutboxEventPublisher publisherWith(Map<String, String> overrides,
                                                           Producer<String, String> producer) {
        SmallRyeConfigBuilder builder = new SmallRyeConfigBuilder()
                .withMapping(OutboxConfig.class)
                .withMapping(OutboxKafkaConfig.class);
        overrides.forEach(builder::withDefaultValue);
        SmallRyeConfig smallRyeConfig = builder.build();
        return new KafkaOutboxEventPublisher(producer, smallRyeConfig.getConfigMapping(OutboxKafkaConfig.class),
                smallRyeConfig.getConfigMapping(OutboxConfig.class));
    }

    private static MockProducer<String, String> mockProducer(boolean autoComplete) {
        return new MockProducer<>(autoComplete, null, new StringSerializer(), new StringSerializer());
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
    void givenHeaderOverrideAllowedButBlank_thenFallsThroughToNextRule() {
        KafkaOutboxEventPublisher publisher = publisherWith(
                Map.of("quarkus.cursus.kafka.allow-topic-override-header", "true"));
        OutboxEvent event = baseEvent()
                .headers(Map.of(KafkaOutboxEventPublisher.HEADER_TOPIC_OVERRIDE, "   "))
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
    void givenTheTopicNamesKafkaReservesForPaths_whenValidating_thenOutboxPublishExceptionThrown() {
        KafkaOutboxEventPublisher publisher = publisherWith(Map.of());
        OutboxEvent event = baseEvent().build();

        assertThatThrownBy(() -> publisher.validateTopicName(".", event)).isInstanceOf(OutboxPublishException.class);
        assertThatThrownBy(() -> publisher.validateTopicName("..", event)).isInstanceOf(OutboxPublishException.class);
    }

    @Test
    void givenNullTopicName_whenValidating_thenOutboxPublishExceptionThrown() {
        KafkaOutboxEventPublisher publisher = publisherWith(Map.of());
        OutboxEvent event = baseEvent().build();

        assertThatThrownBy(() -> publisher.validateTopicName(null, event))
                .isInstanceOf(OutboxPublishException.class);
    }

    /** An illegal topic fails the attempt through the returned future, without reaching the producer. */
    @Test
    void givenHeaderOverrideAllowedWithIllegalTopicName_whenPublishingAsync_thenTheFutureFails() {
        KafkaOutboxEventPublisher publisher = publisherWith(
                Map.of("quarkus.cursus.kafka.allow-topic-override-header", "true"));
        OutboxEvent event = baseEvent()
                .headers(Map.of(KafkaOutboxEventPublisher.HEADER_TOPIC_OVERRIDE, "not a valid topic!"))
                .build();

        CompletableFuture<Void> future = publisher.publishAsync(event);

        assertThatThrownBy(future::get).isInstanceOf(ExecutionException.class)
                .cause().isInstanceOf(OutboxPublishException.class).hasMessageContaining("not a valid topic!");
    }

    @Test
    void givenAnAcknowledgedSend_whenPublishingAsync_thenTheFutureCompletesAndTheRecordIsKeyedByAggregate() {
        MockProducer<String, String> producer = mockProducer(true);
        KafkaOutboxEventPublisher publisher = publisherWith(Map.of(), producer);

        assertThat(publisher.publishAsync(baseEvent().build())).isCompleted();

        ProducerRecord<String, String> record = producer.history().get(0);
        assertThat(record.topic()).isEqualTo("OrderCreated");
        assertThat(record.key()).isEqualTo("agg-1");
        assertThat(record.value()).isEqualTo("{}");
    }

    @Test
    void givenTheBrokerRejectsASend_whenPublishingAsync_thenTheFutureFailsWithItsError() {
        MockProducer<String, String> producer = mockProducer(false);
        KafkaOutboxEventPublisher publisher = publisherWith(Map.of(), producer);

        CompletableFuture<Void> future = publisher.publishAsync(baseEvent().build());
        producer.errorNext(new IllegalStateException("not enough replicas"));

        assertThatThrownBy(future::get).isInstanceOf(ExecutionException.class)
                .cause().hasMessage("not enough replicas");
    }

    /** A send() that throws (here a closed producer) fails the future, and publish() throws the library's exception. */
    @Test
    void givenSendThrows_whenPublishing_thenTheFailureIsAnOutboxPublishException() {
        MockProducer<String, String> producer = mockProducer(true);
        producer.close();
        KafkaOutboxEventPublisher publisher = publisherWith(Map.of(), producer);

        assertThatThrownBy(publisher.publishAsync(baseEvent().build())::get).isInstanceOf(ExecutionException.class)
                .cause().isInstanceOf(OutboxPublishException.class);
        assertThatThrownBy(() -> publisher.publish(baseEvent().build()))
                .isInstanceOf(OutboxPublishException.class)
                .hasMessageContaining("Kafka send failed for event: 1");
    }

    @Test
    void givenEventHeadersNamedLikeStandardOrControlHeaders_thenOnlyTheLibraryValuesAreSent() {
        // e.g. an application copying incoming request headers into the event
        OutboxEvent event = baseEvent().headers(Map.of(
                "correlation-id", "c-1",
                KafkaOutboxEventPublisher.HEADER_EVENT_ID, "spoofed-id",
                KafkaOutboxEventPublisher.HEADER_EVENT_TYPE, "Spoofed",
                "outbox-aggregate-id", "spoofed-aggregate",
                KafkaOutboxEventPublisher.HEADER_TOPIC_OVERRIDE, "other-topic",
                "_outbox_routing_key", "other.key")).build();

        Headers headers = publisherWith(Map.of()).buildHeaders(event);

        assertThat(values(headers, KafkaOutboxEventPublisher.HEADER_EVENT_ID)).containsExactly("1");
        assertThat(values(headers, KafkaOutboxEventPublisher.HEADER_EVENT_TYPE)).containsExactly("OrderCreated");
        assertThat(values(headers, "correlation-id")).containsExactly("c-1");
        assertThat(values(headers, "outbox-aggregate-id")).isEmpty();
        assertThat(values(headers, KafkaOutboxEventPublisher.HEADER_TOPIC_OVERRIDE)).isEmpty();
        assertThat(values(headers, "_outbox_routing_key")).isEmpty();
    }

    private static List<String> values(Headers headers, String key) {
        return StreamSupport.stream(headers.headers(key).spliterator(), false)
                .map(Header::value)
                .map(value -> new String(value, StandardCharsets.UTF_8))
                .toList();
    }
}
