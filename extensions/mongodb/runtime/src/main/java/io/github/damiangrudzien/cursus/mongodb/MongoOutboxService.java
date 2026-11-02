package io.github.damiangrudzien.cursus.mongodb;

import com.mongodb.client.ClientSession;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.internal.OutboxEventPreparer;
import io.github.damiangrudzien.cursus.core.internal.tracing.OutboxTracing;
import io.github.damiangrudzien.cursus.core.spi.OutboxPayloadTransformer;
import io.quarkus.arc.properties.IfBuildProperty;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

/**
 * Entry point for application code to publish outbox events with MongoDB, which has no JTA and so
 * can't use {@code OutboxService}. The event is atomic with the business write only inside the same
 * {@link ClientSession} transaction:
 * <pre>
 * {@code
 * @Inject MongoClient mongoClient;
 * @Inject MongoOutboxService outboxService;
 *
 * public void createOrder(Order order) {
 *     try (ClientSession session = mongoClient.startSession()) {
 *         session.withTransaction(() -> {
 *             orderCollection.insertOne(session, orderDocument(order));
 *
 *             outboxService.publish(OutboxEvent.builder()
 *                 .eventType("OrderCreated")
 *                 .aggregateType("Order")
 *                 .aggregateId(order.getId())
 *                 .payload(jsonSerializer.serialize(order))
 *                 .build(), session);
 *             return null;
 *         });
 *     }
 * }
 * }
 * </pre>
 * Prefer {@code withTransaction}: two transactions publishing for the same aggregate conflict by
 * design, and it retries the second one. With manual transactions, retry a
 * {@code TransientTransactionError} yourself. Delivery is at least once, so consumers must be
 * idempotent: deduplicate on the event id.
 */
@ApplicationScoped
@IfBuildProperty(name = "quarkus.cursus.repository.type", stringValue = "mongodb")
public class MongoOutboxService {

    private static final Logger log = Logger.getLogger(MongoOutboxService.class);

    private final MongoOutboxRepository repository;
    private final Instance<OutboxPayloadTransformer> payloadTransformer;
    private final OutboxTracing tracing;

    // Package-private: the bean's dependencies are not API (CDI needs no public constructor).
    @Inject
    MongoOutboxService(MongoOutboxRepository repository, Instance<OutboxPayloadTransformer> payloadTransformer,
                       OutboxTracing tracing) {
        this.repository = repository;
        this.payloadTransformer = payloadTransformer;
        this.tracing = tracing;
    }

    /**
     * Saves an event in {@code session}'s transaction.
     *
     * @param event   a new event, with the rules of {@code OutboxService.publish}
     * @param session the caller's session, with an active transaction
     * @throws IllegalArgumentException if a required field is blank, or the event sets a lifecycle
     *         field
     * @throws IllegalStateException if {@code session} has no active transaction
     * @throws com.mongodb.MongoException labelled {@code TransientTransactionError}, so that
     *         {@code withTransaction} can retry
     * @throws io.github.damiangrudzien.cursus.core.spi.OutboxPersistenceException if the event
     *         could not be saved
     */
    public void publish(OutboxEvent event, ClientSession session) {
        if (!session.hasActiveTransaction()) {
            throw new IllegalStateException("MongoOutboxService.publish() needs a session with an active "
                    + "transaction, the one your business write runs in (session.withTransaction(...) or "
                    + "session.startTransaction()); without one the event wouldn't be saved atomically with it.");
        }
        OutboxEventPreparer.validate(event);
        log.debugf("Saving outbox event: type=%s, aggregateType=%s, aggregateId=%s",
                event.getEventType(), event.getAggregateType(), event.getAggregateId());
        repository.saveWithSession(OutboxEventPreparer.encode(tracing.capture(event), payloadTransformer), session);
        log.debugf("Outbox event saved: id=%s, type=%s", event.getId(), event.getEventType());
    }
}
