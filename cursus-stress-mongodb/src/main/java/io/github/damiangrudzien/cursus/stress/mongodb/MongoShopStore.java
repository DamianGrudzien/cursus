package io.github.damiangrudzien.cursus.stress.mongodb;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.Filters;
import com.mongodb.client.model.FindOneAndUpdateOptions;
import com.mongodb.client.model.ReturnDocument;
import com.mongodb.client.model.Updates;
import io.github.damiangrudzien.cursus.mongodb.MongoOutboxService;
import io.github.damiangrudzien.cursus.stress.shop.IntentionalRollbackException;
import io.github.damiangrudzien.cursus.stress.shop.Shop;
import io.github.damiangrudzien.cursus.stress.shop.ShopStore;
import io.github.damiangrudzien.cursus.stress.shop.StressEvents;
import io.quarkus.runtime.StartupEvent;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.event.Observes;
import jakarta.inject.Inject;
import jakarta.ws.rs.NotFoundException;
import jakarta.ws.rs.WebApplicationException;
import jakarta.ws.rs.core.Response;
import org.bson.Document;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.util.Date;
import java.util.Map;
import java.util.UUID;
import java.util.function.Function;

/**
 * The shop on MongoDB: business documents written in the same {@link ClientSession} transaction
 * as {@link MongoOutboxService#publish}, run through {@code withTransaction} - how a real MongoDB
 * consumer uses the library. Writes of one aggregate are serialized by the write conflict on its
 * document (and on its outbox sequence counter): {@code withTransaction} retries the loser after
 * the winner committed.
 */
@ApplicationScoped
public class MongoShopStore implements ShopStore {

    static final String ORDERS = "shop_orders";
    static final String INVENTORY = "inventory_items";

    @Inject
    MongoClient mongoClient;

    @Inject
    MongoOutboxService outbox;

    @Inject
    StressEvents events;

    @ConfigProperty(name = "quarkus.mongodb.database")
    String databaseName;

    // Created up front: implicit creation inside concurrent transactions makes them conflict on
    // the creation itself.
    void createCollections(@Observes StartupEvent event) {
        MongoDatabase db = mongoClient.getDatabase(databaseName);
        for (String name : new String[] {ORDERS, INVENTORY}) {
            boolean exists = false;
            for (String existing : db.listCollectionNames()) {
                exists |= existing.equals(name);
            }
            if (!exists) {
                db.createCollection(name);
            }
        }
    }

    private MongoCollection<Document> orders() {
        return mongoClient.getDatabase(databaseName).getCollection(ORDERS);
    }

    private MongoCollection<Document> inventory() {
        return mongoClient.getDatabase(databaseName).getCollection(INVENTORY);
    }

    private <T> T inTransaction(Function<ClientSession, T> work) {
        try (ClientSession session = mongoClient.startSession()) {
            return session.withTransaction(() -> work.apply(session));
        }
    }

    @Override
    public Shop.Order createOrder(String customerId, long amountCents, boolean rollback, boolean poison) {
        return inTransaction(session -> {
            Date now = new Date();
            Document order = new Document("_id", UUID.randomUUID().toString())
                    .append("customerId", customerId)
                    .append("amountCents", amountCents)
                    .append("status", Shop.OrderStatus.CREATED.name())
                    .append("eventSeq", 1L)
                    .append("createdAt", now)
                    .append("updatedAt", now);
            orders().insertOne(session, order);

            outbox.publish(events.orderEvent(order.getString("_id"), "OrderCreated", 1L, poison,
                    Map.of("customerId", customerId, "amountCents", amountCents)), session);

            if (rollback) {
                // Not a MongoException, so withTransaction aborts and rethrows instead of retrying.
                throw new IntentionalRollbackException("Rolling back order " + order.getString("_id") + " on purpose");
            }
            return order(order);
        });
    }

    @Override
    public Shop.Order payOrder(String orderId) {
        return transition(orderId, Shop.OrderStatus.CREATED, Shop.OrderStatus.PAID, "OrderPaid");
    }

    @Override
    public Shop.Order shipOrder(String orderId) {
        return transition(orderId, Shop.OrderStatus.PAID, Shop.OrderStatus.SHIPPED, "OrderShipped");
    }

    private Shop.Order transition(String orderId, Shop.OrderStatus from, Shop.OrderStatus to, String eventType) {
        return inTransaction(session -> {
            Document order = orders().findOneAndUpdate(session,
                    Filters.and(Filters.eq("_id", orderId), Filters.eq("status", from.name())),
                    Updates.combine(Updates.set("status", to.name()), Updates.set("updatedAt", new Date()),
                            Updates.inc("eventSeq", 1L)),
                    new FindOneAndUpdateOptions().returnDocument(ReturnDocument.AFTER));
            if (order == null) {
                Document existing = orders().find(session, Filters.eq("_id", orderId)).first();
                if (existing == null) {
                    throw new NotFoundException("Order " + orderId + " not found");
                }
                throw new WebApplicationException("Order " + orderId + " is " + existing.getString("status")
                        + ", expected " + from, Response.Status.CONFLICT);
            }

            outbox.publish(events.orderEvent(orderId, eventType, order.getLong("eventSeq"), false,
                    Map.of("status", to.name())), session);
            return order(order);
        });
    }

    @Override
    public Shop.StockItem adjustStock(String sku, long delta) {
        return inTransaction(session -> {
            Document item = inventory().findOneAndUpdate(session, Filters.eq("_id", sku),
                    Updates.combine(Updates.inc("quantity", delta), Updates.inc("eventSeq", 1L)),
                    new FindOneAndUpdateOptions().upsert(true).returnDocument(ReturnDocument.AFTER));

            outbox.publish(events.stockEvent(sku, item.getLong("eventSeq"),
                    Map.of("delta", delta, "quantity", item.getLong("quantity"))), session);
            return new Shop.StockItem(sku, item.getLong("quantity"), item.getLong("eventSeq"));
        });
    }

    private static Shop.Order order(Document doc) {
        return new Shop.Order(doc.getString("_id"), doc.getString("customerId"), doc.getLong("amountCents"),
                Shop.OrderStatus.valueOf(doc.getString("status")), doc.getLong("eventSeq"));
    }
}
