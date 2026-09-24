package io.github.damiangrudzien.outbox.stress.shop;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.damiangrudzien.outbox.core.model.OutboxEvent;
import io.github.damiangrudzien.outbox.core.service.OutboxService;
import io.github.damiangrudzien.outbox.kafka.KafkaOutboxEventPublisher;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.util.HashMap;
import java.util.Map;

/**
 * Turns a business change into an outbox event, with the headers the verifier relies on.
 * Must be called inside the caller's business transaction ({@link OutboxService#publish} is
 * {@code MANDATORY}).
 */
@ApplicationScoped
public class DomainEventPublisher {

    public static final String HEADER_SEQ = "x-seq";
    public static final String HEADER_CREATED_AT_MS = "x-created-at-ms";
    public static final String HEADER_SOURCE_INSTANCE = "x-source-instance";
    /** Makes the chaos decorator fail every publish attempt of this event, so it ends up DEAD. */
    public static final String HEADER_POISON = "x-chaos-poison";

    @Inject
    OutboxService outboxService;

    @Inject
    ObjectMapper objectMapper;

    @ConfigProperty(name = "stress.instance-id")
    String instanceId;

    public void publish(String topic, String aggregateType, String aggregateId, String eventType,
                        long seq, boolean poison, Map<String, Object> body) {
        Map<String, String> headers = new HashMap<>();
        headers.put(KafkaOutboxEventPublisher.HEADER_TOPIC_OVERRIDE, topic);
        headers.put(HEADER_SEQ, Long.toString(seq));
        headers.put(HEADER_CREATED_AT_MS, Long.toString(System.currentTimeMillis()));
        headers.put(HEADER_SOURCE_INSTANCE, instanceId);
        if (poison) {
            headers.put(HEADER_POISON, "true");
        }

        Map<String, Object> payload = new HashMap<>(body);
        payload.put("aggregateId", aggregateId);
        payload.put("seq", seq);

        outboxService.publish(OutboxEvent.builder()
                .eventType(eventType)
                .aggregateType(aggregateType)
                .aggregateId(aggregateId)
                .payload(toJson(payload))
                .headers(headers)
                .build());
    }

    private String toJson(Map<String, Object> payload) {
        try {
            return objectMapper.writeValueAsString(payload);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize event payload", e);
        }
    }
}
