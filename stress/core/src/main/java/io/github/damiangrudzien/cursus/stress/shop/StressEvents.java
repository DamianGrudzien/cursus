package io.github.damiangrudzien.cursus.stress.shop;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.kafka.KafkaOutboxEventPublisher;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.util.Base64;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;

/**
 * Turns a business change into an outbox event, with the headers the verifier relies on; a
 * {@link ShopStore} publishes it through its storage's publish path.
 */
@ApplicationScoped
public class StressEvents {

    public static final String HEADER_SEQ = "x-seq";
    public static final String HEADER_CREATED_AT_MS = "x-created-at-ms";
    public static final String HEADER_SOURCE_INSTANCE = "x-source-instance";
    /** {@code RabbitmqOutboxEventPublisher.HEADER_ROUTING_KEY_OVERRIDE} (cursus-rabbitmq isn't a dependency here). */
    static final String HEADER_ROUTING_KEY_OVERRIDE = "_outbox_routing_key";
    /** Makes the chaos decorator fail every publish attempt of this event, so it ends up DEAD. */
    public static final String HEADER_POISON = "x-chaos-poison";

    @Inject
    ObjectMapper objectMapper;

    @ConfigProperty(name = "stress.instance-id")
    String instanceId;

    // Random filler for larger messages (LoadProfile.payloadBytes), made once per run: random so
    // that neither PostgreSQL's TOAST compression nor a broker can shrink it, shared because
    // generating it per event would cost more CPU than the outbox does.
    private volatile String padding = "";

    /** Every following event carries {@code bytes} extra random characters. */
    public void setPaddingBytes(int bytes) {
        if (bytes <= 0) {
            padding = "";
            return;
        }
        byte[] random = new byte[(bytes * 3 + 3) / 4];
        ThreadLocalRandom.current().nextBytes(random);
        padding = Base64.getEncoder().withoutPadding().encodeToString(random).substring(0, bytes);
    }

    public OutboxEvent orderEvent(String orderId, String eventType, long seq, boolean poison, Map<String, Object> body) {
        return event(Shop.ORDER_TOPIC, Shop.ORDER_AGGREGATE, orderId, eventType, seq, poison, body);
    }

    public OutboxEvent stockEvent(String sku, long seq, Map<String, Object> body) {
        return event(Shop.INVENTORY_TOPIC, Shop.INVENTORY_AGGREGATE, sku, "StockAdjusted", seq, false, body);
    }

    // Every event names its destination for both brokers: _outbox_topic for Kafka (all events of
    // one aggregate share a topic and, keyed by aggregateId, a partition) and _outbox_routing_key
    // for RabbitMQ (one queue per topic, see RabbitmqTopology) - the only way per-aggregate order
    // can hold on either. The other broker's header just travels along as an ordinary header.
    private OutboxEvent event(String topic, String aggregateType, String aggregateId, String eventType,
                              long seq, boolean poison, Map<String, Object> body) {
        Map<String, String> headers = new HashMap<>();
        headers.put(KafkaOutboxEventPublisher.HEADER_TOPIC_OVERRIDE, topic);
        headers.put(HEADER_ROUTING_KEY_OVERRIDE, topic);
        headers.put(HEADER_SEQ, Long.toString(seq));
        headers.put(HEADER_CREATED_AT_MS, Long.toString(System.currentTimeMillis()));
        headers.put(HEADER_SOURCE_INSTANCE, instanceId);
        if (poison) {
            headers.put(HEADER_POISON, "true");
        }

        Map<String, Object> payload = new HashMap<>(body);
        payload.put("aggregateId", aggregateId);
        payload.put("seq", seq);
        if (!padding.isEmpty()) {
            payload.put("padding", padding);
        }

        return OutboxEvent.builder()
                .eventType(eventType)
                .aggregateType(aggregateType)
                .aggregateId(aggregateId)
                .payload(toJson(payload))
                .headers(headers)
                .build();
    }

    private String toJson(Map<String, Object> payload) {
        try {
            return objectMapper.writeValueAsString(payload);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize event payload", e);
        }
    }
}
