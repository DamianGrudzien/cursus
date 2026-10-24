package io.github.damiangrudzien.cursus.stress.jdbc;

import io.github.damiangrudzien.cursus.core.service.OutboxService;
import io.github.damiangrudzien.cursus.stress.shop.IntentionalRollbackException;
import io.github.damiangrudzien.cursus.stress.shop.Shop;
import io.github.damiangrudzien.cursus.stress.shop.ShopStore;
import io.github.damiangrudzien.cursus.stress.shop.StressEvents;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import jakarta.persistence.EntityManager;
import jakarta.persistence.LockModeType;
import jakarta.transaction.Transactional;
import jakarta.ws.rs.NotFoundException;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.Response;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.time.Instant;
import java.util.Map;
import java.util.UUID;

/**
 * The shop on a JDBC database (PostgreSQL, MySQL or MariaDB - this source is compiled into
 * cursus-stress-jdbc, -mysql and -mariadb): Hibernate ORM Panache entities, with
 * {@link OutboxService#publish} sharing their JTA transaction - how a real JDBC consumer uses the
 * library. Writes of one aggregate are serialized by {@code PESSIMISTIC_WRITE} on its row.
 */
@ApplicationScoped
public class JdbcShopStore implements ShopStore {

    @Inject
    OutboxService outbox;

    @Inject
    StressEvents events;

    @Inject
    EntityManager entityManager;

    @ConfigProperty(name = "quarkus.datasource.db-kind")
    String dbKind;

    @Override
    @Transactional
    public Shop.Order createOrder(String customerId, long amountCents, boolean rollback, boolean poison) {
        Instant now = Instant.now();
        ShopOrder order = new ShopOrder();
        order.id = UUID.randomUUID().toString();
        order.customerId = customerId;
        order.amountCents = amountCents;
        order.status = Shop.OrderStatus.CREATED;
        order.eventSeq = 1;
        order.createdAt = now;
        order.updatedAt = now;
        order.persist();

        outbox.publish(events.orderEvent(order.id, "OrderCreated", order.eventSeq, poison,
                Map.of("customerId", customerId, "amountCents", amountCents)));

        if (rollback) {
            throw new IntentionalRollbackException("Rolling back order " + order.id + " on purpose");
        }
        return order.view();
    }

    @Override
    @Transactional
    public Shop.Order payOrder(String orderId) {
        return transition(orderId, Shop.OrderStatus.CREATED, Shop.OrderStatus.PAID, "OrderPaid");
    }

    @Override
    @Transactional
    public Shop.Order shipOrder(String orderId) {
        return transition(orderId, Shop.OrderStatus.PAID, Shop.OrderStatus.SHIPPED, "OrderShipped");
    }

    private Shop.Order transition(String orderId, Shop.OrderStatus from, Shop.OrderStatus to, String eventType) {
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

        outbox.publish(events.orderEvent(order.id, eventType, order.eventSeq, false, Map.of("status", to.name())));
        return order.view();
    }

    @Override
    @Transactional
    public Shop.StockItem adjustStock(String sku, long delta) {
        // Concurrent first adjustments of the same SKU must not race on the INSERT. On MySQL/MariaDB
        // not INSERT IGNORE: on an existing row it takes a shared lock, and two transactions of a
        // hot SKU then deadlock upgrading it for the FOR UPDATE below. ON DUPLICATE KEY UPDATE
        // takes the exclusive lock straight away.
        entityManager.createNativeQuery(Dialect.of(dbKind) == Dialect.POSTGRESQL
                        ? "INSERT INTO inventory_item (sku, quantity, event_seq) VALUES (?1, 0, 0) ON CONFLICT (sku) DO NOTHING"
                        : "INSERT INTO inventory_item (sku, quantity, event_seq) VALUES (?1, 0, 0) ON DUPLICATE KEY UPDATE sku = sku")
                .setParameter(1, sku)
                .executeUpdate();
        InventoryItem item = InventoryItem.findById(sku, LockModeType.PESSIMISTIC_WRITE);
        item.quantity += delta;
        item.eventSeq++;

        outbox.publish(events.stockEvent(sku, item.eventSeq, Map.of("delta", delta, "quantity", item.quantity)));
        return item.view();
    }
}
