package io.github.damiangrudzien.cursus.kafka;

import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.github.damiangrudzien.cursus.core.internal.OutboxHeaderNames;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.spi.OutboxEventPublisher;
import io.github.damiangrudzien.cursus.core.spi.OutboxPublishException;
import io.github.damiangrudzien.cursus.kafka.internal.KafkaProducerFactory;
import io.quarkus.arc.properties.IfBuildProperty;
import io.smallrye.common.annotation.Identifier;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.header.internals.RecordHeaders;
import org.jboss.logging.Logger;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.Set;
import java.util.concurrent.TimeoutException;
import java.util.regex.Pattern;

/**
 * {@link OutboxEventPublisher} for Kafka. The record key is always the {@code aggregateId}, which
 * keeps an aggregate's events in one partition, and so in order.
 * <p>
 * The topic is, in this order:
 * <ol>
 *   <li>the {@code _outbox_topic} event header, with
 *       {@code quarkus.cursus.kafka.allow-topic-override-header};</li>
 *   <li>{@code {aggregateType}.{eventType}}, with
 *       {@code quarkus.cursus.kafka.use-aggregate-type-as-topic-prefix};</li>
 *   <li>{@code quarkus.cursus.kafka.topic-prefix} + {@code eventType}.</li>
 * </ol>
 * An illegal topic name fails the attempt without a broker round trip.
 */
@ApplicationScoped
@IfBuildProperty(name = "quarkus.cursus.publisher.type", stringValue = "kafka", enableIfMissing = true)
public class KafkaOutboxEventPublisher implements OutboxEventPublisher {

    private static final Logger log = Logger.getLogger(KafkaOutboxEventPublisher.class);

    /** Overrides the topic, honored only with {@code quarkus.cursus.kafka.allow-topic-override-header}. */
    public static final String HEADER_TOPIC_OVERRIDE = "_outbox_topic";

    /** Standard header forwarded to Kafka: the logical event type name. */
    public static final String HEADER_EVENT_TYPE = "outbox-event-type";

    /** Standard header forwarded to Kafka: the aggregate type. */
    public static final String HEADER_AGGREGATE_TYPE = "outbox-aggregate-type";

    /** Standard header forwarded to Kafka: the outbox event UUID. */
    public static final String HEADER_EVENT_ID = "outbox-event-id";

    // An event header of the same name is dropped (see OutboxHeaderNames): Kafka allows repeated
    // keys, and a consumer reading the last one would get the event's value.
    private static final Set<String> STANDARD_HEADERS = Set.of(HEADER_EVENT_ID, HEADER_EVENT_TYPE, HEADER_AGGREGATE_TYPE);

    // Kafka's legal topic names (its own check is an internal class).
    private static final Pattern VALID_TOPIC_NAME = Pattern.compile("[a-zA-Z0-9._-]{1,249}");

    private final KafkaProducer<String, String> producer;
    private final OutboxKafkaConfig config;
    private final Duration publishTimeout;

    // Package-private: the bean's dependencies are not API (CDI needs no public constructor).
    @Inject
    KafkaOutboxEventPublisher(@Identifier(KafkaProducerFactory.PRODUCER) KafkaProducer<String, String> producer,
                              OutboxKafkaConfig config,
                              OutboxConfig outboxConfig) {
        this.producer = producer;
        this.config = config;
        this.publishTimeout = outboxConfig.publish().timeout();
    }

    @Override
    public void publish(OutboxEvent event) {
        ProducerRecord<String, String> record = toProducerRecord(event);

        try {
            Future<RecordMetadata> future = producer.send(record);
            RecordMetadata metadata = future.get(publishTimeout.toNanos(), TimeUnit.NANOSECONDS);
            log.debugf("Kafka ack: topic=%s, partition=%s, offset=%s",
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
    public CompletableFuture<Void> publishAsync(OutboxEvent event) {
        ProducerRecord<String, String> record = toProducerRecord(event);

        CompletableFuture<Void> completableFuture = new CompletableFuture<>();
        try {
            producer.send(record, (metadata, exception) -> {
                if (exception == null) {
                    completableFuture.complete(null);
                } else {
                    completableFuture.completeExceptionally(exception);
                }
            });
        } catch (org.apache.kafka.common.errors.InterruptException e) {
            // KafkaProducer doesn't restore the interrupt flag itself.
            Thread.currentThread().interrupt();
            throw new OutboxPublishException("Kafka send interrupted for event: " + event.getId(), e);
        } catch (Exception e) {
            throw new OutboxPublishException("Kafka send exception for event: " + event.getId(), e);
        }
        return completableFuture;
    }

    private ProducerRecord<String, String> toProducerRecord(OutboxEvent event) {
        String topic = resolveTopic(event);
        validateTopicName(topic, event);
        String key = event.getAggregateId();
        String value = event.getPayload();

        RecordHeaders kafkaHeaders = buildHeaders(event);
        ProducerRecord<String, String> record = new ProducerRecord<>(topic, null, key, value, kafkaHeaders);

        log.debugf("Sending outbox event to Kafka: topic=%s, key=%s, eventId=%s",
                topic, key, event.getId());
        return record;
    }
    // Package-private for KafkaOutboxEventPublisherTest.
    String resolveTopic(OutboxEvent event) {
        if (config.allowTopicOverrideHeader()) {
            String headerTopic = event.getHeaders().get(HEADER_TOPIC_OVERRIDE);
            if (headerTopic != null && !headerTopic.isBlank()) {
                return headerTopic;
            }
        }

        if (config.useAggregateTypeAsTopicPrefix()
                && event.getAggregateType() != null
                && !event.getAggregateType().isBlank()) {
            return event.getAggregateType() + "." + event.getEventType();
        }

        if (event.getEventType() == null || event.getEventType().isBlank()) {
            throw new OutboxPublishException("Cannot resolve a Kafka topic for event " + event.getId()
                    + ": it has no eventType");
        }
        return config.topicPrefix().orElse("") + event.getEventType();
    }

    // Package-private for KafkaOutboxEventPublisherTest. Checks every resolved name, because the
    // prefix and the event and aggregate types are application strings too.
    void validateTopicName(String topic, OutboxEvent event) {
        if (topic == null || !VALID_TOPIC_NAME.matcher(topic).matches()) {
            throw new OutboxPublishException(
                    "Resolved Kafka topic name is invalid for event " + event.getId() + ": [" + topic + "]");
        }
    }

    // Package-private for KafkaOutboxEventPublisherTest.
    RecordHeaders buildHeaders(OutboxEvent event) {
        RecordHeaders headers = new RecordHeaders();

        addHeader(headers, HEADER_EVENT_ID, event.getId());
        addHeader(headers, HEADER_EVENT_TYPE, event.getEventType());
        if (event.getAggregateType() != null) {
            addHeader(headers, HEADER_AGGREGATE_TYPE, event.getAggregateType());
        }

        // The event's own headers, except control headers and the standard names above.
        event.getHeaders().forEach((k, v) -> {
            if (!OutboxHeaderNames.isControl(k) && !STANDARD_HEADERS.contains(k)) {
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
