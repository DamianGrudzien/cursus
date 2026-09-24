package io.github.damiangrudzien.outbox.stress.shop;

import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.persistence.LockModeType;
import jakarta.transaction.Transactional;
import jakarta.ws.rs.NotFoundException;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.Response;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

@ApplicationScoped
public class OrderService {

    public static final String TOPIC = "shop.orders";
    public static final String AGGREGATE_TYPE = "Order";

    @Inject
    DomainEventPublisher events;

    /**
     * @param rollback throw after both writes, so the transaction rolls back
     * @param poison   mark the OrderCreated event so the chaos decorator never lets it through
     */
    @Transactional
    public ShopOrder create(String customerId, long amountCents, boolean rollback, boolean poison) {
        Instant now = Instant.now();
        ShopOrder order = new ShopOrder();
        order.id = UUID.randomUUID().toString();
        order.customerId = customerId;
        order.amountCents = amountCents;
        order.status = ShopOrder.Status.CREATED;
        order.eventSeq = 1;
        order.createdAt = now;
        order.updatedAt = now;
        order.persist();

        events.publish(TOPIC, AGGREGATE_TYPE, order.id, "OrderCreated", order.eventSeq, poison,
                Map.of("customerId", customerId, "amountCents", amountCents));

        if (rollback) {
            throw new IntentionalRollbackException("Rolling back order " + order.id + " on purpose");
        }
        return order;
    }

    @Transactional
    public ShopOrder pay(String orderId) {
        return transition(orderId, ShopOrder.Status.CREATED, ShopOrder.Status.PAID, "OrderPaid");
    }

    @Transactional
    public ShopOrder ship(String orderId) {
        return transition(orderId, ShopOrder.Status.PAID, ShopOrder.Status.SHIPPED, "OrderShipped");
    }

    private ShopOrder transition(String orderId, ShopOrder.Status from, ShopOrder.Status to, String eventType) {
        ShopOrder order = ShopOrder.findById(orderId, LockModeType.PESSIMISTIC_WRITE);
        if (order == null) {
            throw new NotFoundException("Order " + orderId + " not found");
        }
        if (order.status != from) {
            throw new WebApplicationException("Order " + orderId + " is " + order.status + ", expected " + from,
                    Response.Status.CONFLICT);
        }
        order.status = to;
        order.eventSeq++;
        order.updatedAt = Instant.now();

        events.publish(TOPIC, AGGREGATE_TYPE, order.id, eventType, order.eventSeq, false,
                Map.of("status", to.name()));
        return order;
    }
}
