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
 * Kafka implementation of {@link OutboxEventPublisher}. Registered as an {@code @ApplicationScoped}
 * CDI bean and driven by {@code OutboxProcessor}, which sends every claimed event through
 * {@link #publishAsync(OutboxEvent)} using the shared {@link KafkaProducer} produced by
 * {@code KafkaProducerFactory}.
 * <p>
 * Topic resolution ({@link #resolveTopic(OutboxEvent)}), checked in this order:
 * <ol>
 *   <li>The {@code _outbox_topic} event header, if present and
 *       {@code quarkus.cursus.kafka.allow-topic-override-header} is {@code true} (default: {@code false}
 *       — this is an explicit opt-in, since {@code OutboxEvent.headers} is application-supplied
 *       data)</li>
 *   <li>{@code {aggregateType}.{eventType}}, if
 *       {@code quarkus.cursus.kafka.use-aggregate-type-as-topic-prefix=true} and the event has a
 *       non-blank {@code aggregateType}</li>
 *   <li>{@code quarkus.cursus.kafka.topic-prefix} (if set) + {@code eventType} — always applies,
 *       since {@code eventType} is mandatory; an event without one (possible only from a custom
 *       repository) fails with {@link OutboxPublishException}</li>
 * </ol>
 * Whichever step resolves the topic, the result is validated against Kafka's legal topic-name
 * charset before every send ({@code toProducerRecord}) — an invalid name fails the same way any
 * other publish failure does (FAILED, then retried/DEAD per {@code quarkus.cursus.retry.*}), not with a
 * broker round-trip first.
 * <p>
 * The Kafka message key is always the event's {@code aggregateId}, which keeps every event for
 * a given aggregate in the same partition and therefore delivered in order.
 */
@ApplicationScoped
@IfBuildProperty(name = "quarkus.cursus.publisher.type", stringValue = "kafka", enableIfMissing = true)
public class KafkaOutboxEventPublisher implements OutboxEventPublisher {

    private static final Logger log = Logger.getLogger(KafkaOutboxEventPublisher.class);

    /**
     * Header name that allows an individual event to override the destination topic. Only
     * honored when {@code quarkus.cursus.kafka.allow-topic-override-header} is {@code true}.
     */
    public static final String HEADER_TOPIC_OVERRIDE = "_outbox_topic";

    /** Standard header forwarded to Kafka: the logical event type name. */
    public static final String HEADER_EVENT_TYPE = "outbox-event-type";

    /** Standard header forwarded to Kafka: the aggregate type. */
    public static final String HEADER_AGGREGATE_TYPE = "outbox-aggregate-type";

    /** Standard header forwarded to Kafka: the outbox event UUID. */
    public static final String HEADER_EVENT_ID = "outbox-event-id";

    // Always the library's values: an event header of the same name is dropped (see
    // OutboxHeaderNames) - Kafka allows repeated header keys, and a consumer reading the last one
    // would otherwise get the event's own value.
    private static final Set<String> STANDARD_HEADERS = Set.of(HEADER_EVENT_ID, HEADER_EVENT_TYPE, HEADER_AGGREGATE_TYPE);

    // Kafka's own legal topic-name charset (see org.apache.kafka.common.internals.Topic —
    // not reused directly to avoid depending on an internal class), checked against every
    // resolved topic name regardless of which resolution step produced it. This is a shape
    // check, not a trust check: quarkus.cursus.kafka.allow-topic-override-header (default false) is
    // still the actual control for whether a header can influence the topic at all.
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
            // The only case among producer.send()'s synchronous exceptions that actually
            // corresponds to this thread being interrupted (e.g. blocked waiting for
            // cluster metadata). KafkaProducer does not restore the interrupt flag itself,
            // so callers relying on it (like OutboxProcessor's future.get()) need us to.
            Thread.currentThread().interrupt();
            throw new OutboxPublishException("Kafka send interrupted for event: " + event.getId(), e);
        } catch (Exception e) {
            // Anything else here (SerializationException, BufferExhaustedException, a plain
            // KafkaException, ...) has nothing to do with thread interruption — setting the
            // interrupt flag for these would be a bug: it could cause an unrelated, later
            // blocking call on this same thread (e.g. the batch-processing loop in
            // OutboxProcessor) to fail with a spurious InterruptedException.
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

    // ---- Topic resolution ----

    // Package-private, not private: lets KafkaOutboxEventPublisherTest exercise this pure
    // resolution logic directly with a plain OutboxConfig, without needing a real KafkaProducer
    // or broker connection at all.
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

    // Package-private, not private: same reason as resolveTopic() — lets
    // KafkaOutboxEventPublisherTest exercise it directly. Called for every resolved topic, not
    // only header overrides: quarkus.cursus.kafka.topic-prefix and eventType/aggregateType are also
    // application-supplied strings, not a fixed enum, so a typo or an unexpected character in any
    // of them can just as easily produce an illegal topic name — this is a uniform shape check on
    // the final result, not specific to one resolution path. Thrown from within
    // toProducerRecord(), called before the try blocks in publish()/publishAsync() even start —
    // OutboxProcessor's own catch-all around publishAsync() (see processAsyncEvent()'s Javadoc)
    // turns this into the same FAILED/retry/DEAD handling as any other publish failure, it just
    // never reaches the broker first.
    void validateTopicName(String topic, OutboxEvent event) {
        if (topic == null || !VALID_TOPIC_NAME.matcher(topic).matches()) {
            throw new OutboxPublishException(
                    "Resolved Kafka topic name is invalid for event " + event.getId() + ": [" + topic + "]");
        }
    }

    // ---- Header building ----

    // Package-private for KafkaOutboxEventPublisherTest.
    RecordHeaders buildHeaders(OutboxEvent event) {
        RecordHeaders headers = new RecordHeaders();

        // Standard outbox metadata headers
        addHeader(headers, HEADER_EVENT_ID, event.getId());
        addHeader(headers, HEADER_EVENT_TYPE, event.getEventType());
        if (event.getAggregateType() != null) {
            addHeader(headers, HEADER_AGGREGATE_TYPE, event.getAggregateType());
        }

        // Forward the event's own headers, except control headers and the standard names above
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
