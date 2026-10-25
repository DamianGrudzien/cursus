package io.github.damiangrudzien.cursus.example;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.service.OutboxService;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.core.Response;

import java.math.BigDecimal;
import java.net.URI;

/**
 * Creates an order and its {@code OrderCreated} event in one transaction: both commit, or neither.
 * Cursus publishes the event to the Kafka topic {@code OrderCreated} afterwards.
 */
@Path("/orders")
public class OrderResource {

    public record NewOrder(String customer, BigDecimal total) {
    }

    @Inject
    OutboxService outbox;

    @Inject
    ObjectMapper json;

    @POST
    @Transactional
    public Response create(NewOrder request) throws JsonProcessingException {
        ShopOrder order = new ShopOrder();
        order.customer = request.customer();
        order.total = request.total();
        order.persist();

        outbox.publish(OutboxEvent.builder()
                .eventType("OrderCreated")
                .aggregateType("Order")
                .aggregateId(order.id.toString())
                .payload(json.writeValueAsString(new OrderCreated(order.id, order.customer, order.total)))
                .build());

        return Response.created(URI.create("/orders/" + order.id)).entity(order).build();
    }
}
