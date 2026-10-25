package io.github.damiangrudzien.cursus.example;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.smallrye.common.annotation.Blocking;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.header.Header;
import org.eclipse.microprofile.reactive.messaging.Incoming;
import org.jboss.logging.Logger;

import java.nio.charset.StandardCharsets;
import java.time.Instant;

/**
 * An idempotent consumer of {@code OrderCreated} — in a real system another service. A redelivered
 * event (same {@code outbox-event-id}) is skipped: the id and the shipment are written in one
 * transaction, and the id is the table's primary key.
 */
@ApplicationScoped
public class ShippingConsumer {

    private static final Logger log = Logger.getLogger(ShippingConsumer.class);

    @Inject
    ObjectMapper json;

    @Incoming("order-created")
    @Blocking
    @Transactional
    public void onOrderCreated(ConsumerRecord<String, String> record) throws JsonProcessingException {
        Header id = record.headers().lastHeader("outbox-event-id");
        String eventId = new String(id.value(), StandardCharsets.UTF_8);
        if (ProcessedEvent.findById(eventId) != null) {
            log.infof("Event %s already processed, skipped", eventId);
            return;
        }
        ProcessedEvent processed = new ProcessedEvent();
        processed.eventId = eventId;
        processed.processedAt = Instant.now();
        processed.persist();

        OrderCreated event = json.readValue(record.value(), OrderCreated.class);
        Shipment shipment = new Shipment();
        shipment.orderId = event.orderId();
        shipment.customer = event.customer();
        shipment.persist();
        log.infof("Shipping order %s for %s", event.orderId(), event.customer());
    }
}
