package io.github.damiangrudzien.cursus.mongodb.deployment;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.spi.OutboxEventPublisher;
import io.github.damiangrudzien.cursus.mongodb.MongoOutboxService;
import io.quarkus.mongodb.MongoClientName;
import io.quarkus.test.QuarkusUnitTest;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.inject.Inject;
import org.bson.Document;
import org.jboss.shrinkwrap.api.ShrinkWrap;
import org.jboss.shrinkwrap.api.spec.JavaArchive;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;

import static org.junit.jupiter.api.Assertions.assertEquals;

/**
 * {@code quarkus.cursus.mongodb.client} pointing at a named client (MongoDB via Dev Services):
 * the collection is created in that client's database, and {@code MongoOutboxService} writes there
 * in a session of that client.
 */
public class NamedClientTest {

    @RegisterExtension
    static final QuarkusUnitTest test = new QuarkusUnitTest()
            .setArchiveProducer(() -> ShrinkWrap.create(JavaArchive.class).addClasses(StubPublisher.class))
            .overrideConfigKey("quarkus.cursus.repository.type", "mongodb")
            .overrideConfigKey("quarkus.cursus.mongodb.client", "orders")
            .overrideConfigKey("quarkus.mongodb.orders.database", "shop")
            .overrideConfigKey("quarkus.cursus.enabled", "false");

    @Inject
    @MongoClientName("orders")
    MongoClient orders;

    @Inject
    MongoOutboxService outbox;

    @Test
    void theOutboxLivesInTheNamedClientsDatabase() {
        try (ClientSession session = orders.startSession()) {
            session.withTransaction(() -> {
                outbox.publish(OutboxEvent.builder()
                        .id("named-1")
                        .eventType("OrderCreated")
                        .aggregateType("Order")
                        .aggregateId("order-1")
                        .payload("{}")
                        .build(), session);
                return null;
            });
        }

        Document stored = orders.getDatabase("shop").getCollection("outbox_events")
                .find(new Document("_id", "named-1")).first();
        assertEquals("PENDING", stored.getString("status"));
    }

    /** No publisher module in this test; OutboxProcessor still needs a publisher bean. */
    @ApplicationScoped
    public static class StubPublisher implements OutboxEventPublisher {
        @Override
        public void publish(OutboxEvent event) {
        }
    }
}
