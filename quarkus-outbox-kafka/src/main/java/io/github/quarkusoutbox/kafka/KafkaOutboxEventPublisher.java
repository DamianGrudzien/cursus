package io.github.quarkusoutbox.kafka;

import io.github.quarkusoutbox.core.config.OutboxConfig;
import io.github.quarkusoutbox.core.model.OutboxEvent;
import io.github.quarkusoutbox.core.spi.OutboxEventPublisher;
import io.github.quarkusoutbox.core.spi.OutboxPublishException;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.producer.Callback;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.jspecify.annotations.NonNull;

import java.nio.charset.StandardCharsets;
import java.util.concurrent.*;

/**
 * Kafka implementation of {@link OutboxEventPublisher}.
 * <p>
 * Topic resolution strategy (in order of priority):
 * <ol>
 *   <li>Event header {@code _outbox_topic} if present</li>
 *   <li>{@code outbox.kafka.use-aggregate-type-as-topic-prefix=true}
 *       → {@code {aggregateType}.{eventType}}</li>
 *   <li>{@code outbox.kafka.topic-prefix} + {@code eventType}</li>
 *   <li>Fallback to {@code outbox.kafka.default-topic}</li>
 * </ol>
 *
 * The Kafka message key is set to {@code aggregateId} to preserve ordering per aggregate.
 */
@Slf4j
@ApplicationScoped
public class KafkaOutboxEventPublisher implements OutboxEventPublisher {

    /** Header name that allows the event to override the destination topic. */
    public static final String HEADER_TOPIC_OVERRIDE = "_outbox_topic";

    /** Standard header forwarded to Kafka: the logical event type name. */
    public static final String HEADER_EVENT_TYPE = "outbox-event-type";

    /** Standard header forwarded to Kafka: the aggregate type. */
    public static final String HEADER_AGGREGATE_TYPE = "outbox-aggregate-type";

    /** Standard header forwarded to Kafka: the outbox event UUID. */
    public static final String HEADER_EVENT_ID = "outbox-event-id";

    private static final long SEND_TIMEOUT_SECONDS = 10;

    private final KafkaProducer<String, String> producer;
    private final OutboxConfig config;

    @Inject
    public KafkaOutboxEventPublisher(KafkaProducer<String, String> producer, OutboxConfig config) {
        this.producer = producer;
        this.config = config;
    }

    @Override
    public void publish(OutboxEvent event) {
        ProducerRecord<String, String> record = getProducerRecord(event);

        try {
            Future<RecordMetadata> future = producer.send(record);
            RecordMetadata metadata = future.get(SEND_TIMEOUT_SECONDS, TimeUnit.SECONDS);
            log.debug("Kafka ack: topic={}, partition={}, offset={}",
                    metadata.topic(), metadata.partition(), metadata.offset());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new OutboxPublishException("Kafka send interrupted for event: " + event.getId(), e);
        } catch (ExecutionException e) {
            throw new OutboxPublishException("Kafka send failed for event: " + event.getId(), e.getCause());
        } catch (TimeoutException e) {
            throw new OutboxPublishException("Kafka send timed out for event: " + event.getId(), e);
        }
    }

    @Override
    public String publisherName() {
        return "KafkaOutboxEventPublisher";
    }

    @Override
    public CompletableFuture<Void> publishAsync(OutboxEvent event) {
        ProducerRecord<String, String> record = getProducerRecord(event);

        CompletableFuture<Void> completableFuture = new CompletableFuture<>();
        try {
            producer.send(record, (metadata, exception) -> {
            if (exception == null) {
                completableFuture.complete(null);
            } else {
                completableFuture.completeExceptionally(exception);
            }
            });
        } catch (Exception e) {
            Thread.currentThread().interrupt();
            throw new OutboxPublishException("Kafka send exception for event: " + event.getId(), e);
        }
        return completableFuture;
    }

    private @NonNull ProducerRecord<String, String> getProducerRecord(OutboxEvent event) {
        String topic = resolveTopic(event);
        String key = event.getAggregateId();
        String value = event.getPayload();

        RecordHeaders kafkaHeaders = buildHeaders(event);
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, null, key, value, kafkaHeaders);

        log.debug("Sending outbox event to Kafka: topic={}, key={}, eventId={}",
                topic, key, event.getId());
        return record;
    }
    // ---- Topic resolution ----

    private String resolveTopic(OutboxEvent event) {
        // 1. Explicit override via header
        String headerTopic = event.getHeaders().get(HEADER_TOPIC_OVERRIDE);
        if (headerTopic != null && !headerTopic.isBlank()) {
            return headerTopic;
        }

        // 2. aggregateType.eventType pattern
        if (config.kafka().useAggregateTypeAsTopicPrefix()
                && event.getAggregateType() != null
                && !event.getAggregateType().isBlank()) {
            return event.getAggregateType() + "." + event.getEventType();
        }

        // 3. Prefix + eventType
        if (event.getEventType() != null && !event.getEventType().isBlank()) {
            return config.kafka().topicPrefix().orElse("") + event.getEventType();
        }

        // 4. Default topic fallback
        return config.kafka().defaultTopic();
    }

    // ---- Header building ----

    private RecordHeaders buildHeaders(OutboxEvent event) {
        RecordHeaders headers = new RecordHeaders();

        // Standard outbox metadata headers
        addHeader(headers, HEADER_EVENT_ID, event.getId());
        addHeader(headers, HEADER_EVENT_TYPE, event.getEventType());
        if (event.getAggregateType() != null) {
            addHeader(headers, HEADER_AGGREGATE_TYPE, event.getAggregateType());
        }

        // Forward any custom headers from the event (excluding internal ones)
        event.getHeaders().forEach((k, v) -> {
            if (!HEADER_TOPIC_OVERRIDE.equals(k)) {
                addHeader(headers, k, v);
            }
        });

        return headers;
    }

    private void addHeader(RecordHeaders headers, String key, String value) {
        if (value != null) {
            headers.add(key, value.getBytes(StandardCharsets.UTF_8));
        }
    }
}
