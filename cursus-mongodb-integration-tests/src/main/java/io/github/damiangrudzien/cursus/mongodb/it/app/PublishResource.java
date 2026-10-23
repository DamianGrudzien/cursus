package io.github.damiangrudzien.cursus.mongodb.it.app;

import com.mongodb.client.ClientSession;
import com.mongodb.client.MongoClient;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.mongodb.MongoOutboxService;
import jakarta.inject.Inject;
import jakarta.ws.rs.Consumes;
import jakarta.ws.rs.POST;
import jakarta.ws.rs.Path;
import jakarta.ws.rs.core.MediaType;
import org.bson.Document;
import org.eclipse.microprofile.config.inject.ConfigProperty;

import java.time.Instant;
import java.util.List;
import java.util.Map;

/**
 * The one entry point of this module's application: lets a black-box test — {@code
 * PackagedEndToEndIT}, run against the packaged jar and, with {@code -Dnative}, against the native
 * executable — enqueue outbox events the way a real MongoDB consumer does: a business write and the
 * events in one {@link ClientSession} transaction, through {@link MongoOutboxService}.
 */
@Path("/outbox-it/events")
public class PublishResource {

    /** One event to enqueue; {@code createdAt} is optional (defaults to now). */
    public record EventRequest(String id, String eventType, String aggregateId, String payload, Instant createdAt) {
    }

    @Inject
    MongoClient mongoClient;

    @Inject
    MongoOutboxService outboxService;

    @ConfigProperty(name = "quarkus.mongodb.database", defaultValue = "outbox")
    String database;

    /** Stores one "order" document and enqueues all events in the same transaction, in list order. */
    @POST
    @Consumes(MediaType.APPLICATION_JSON)
    public void publish(List<EventRequest> events) {
        try (ClientSession session = mongoClient.startSession()) {
            session.withTransaction(() -> {
                mongoClient.getDatabase(database).getCollection("orders")
                        .insertOne(session, new Document("events", events.size()));
                for (EventRequest request : events) {
                    outboxService.publish(OutboxEvent.builder()
                            .id(request.id())
                            .eventType(request.eventType())
                            .aggregateType("Order")
                            .aggregateId(request.aggregateId())
                            .payload(request.payload())
                            .headers(Map.of())
                            .createdAt(request.createdAt() != null ? request.createdAt() : Instant.now())
                            .build(), session);
                }
                return null;
            });
        }
    }
}
