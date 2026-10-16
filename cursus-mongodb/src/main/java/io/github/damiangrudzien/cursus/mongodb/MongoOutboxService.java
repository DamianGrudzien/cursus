package io.github.damiangrudzien.cursus.mongodb;

import com.mongodb.client.ClientSession;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.internal.OutboxEventPreparer;
import io.github.damiangrudzien.cursus.core.spi.OutboxPayloadTransformer;
import io.quarkus.arc.properties.IfBuildProperty;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import org.jboss.logging.Logger;

/**
 * MongoDB-specific entry point for application code to publish outbox events — the counterpart
 * of {@code OutboxService} for this storage backend, needed because MongoDB has no JTA/XA
 * participation (see {@link MongoOutboxRepository}'s class Javadoc for the full explanation).
 * <p>
 * <b>This only gives a real atomicity guarantee when the business write happens inside the exact
 * same {@link ClientSession}'s transaction</b>, against the same MongoDB deployment:
 * <pre>
 * // Usage example in a business service:
 * {@code
 * @Inject MongoClient mongoClient;
 * @Inject MongoOutboxService outboxService;
 *
 * public void createOrder(Order order) {
 *     try (ClientSession session = mongoClient.startSession()) {
 *         session.startTransaction();
 *         orderCollection.insertOne(session, orderDocument(order));
 *
 *         outboxService.publish(OutboxEvent.builder()
 *             .eventType("OrderCreated")
 *             .aggregateType("Order")
 *             .aggregateId(order.getId())
 *             .payload(jsonSerializer.serialize(order))
 *             .build(), session);
 *
 *         session.commitTransaction();
 *     }
 * }
 * }
 * </pre>
 * Deliberately not {@code @Transactional}: that annotation is JTA-specific and has nothing to
 * enlist a {@code ClientSession} into — the caller manages the session's transaction boundary
 * directly instead.
 */
@ApplicationScoped
@IfBuildProperty(name = "quarkus.cursus.repository.type", stringValue = "mongodb")
public class MongoOutboxService {

    private static final Logger log = Logger.getLogger(MongoOutboxService.class);

    private final MongoOutboxRepository repository;
    private final Instance<OutboxPayloadTransformer> payloadTransformer;

    @Inject
    public MongoOutboxService(MongoOutboxRepository repository, Instance<OutboxPayloadTransformer> payloadTransformer) {
        this.repository = repository;
        this.payloadTransformer = payloadTransformer;
    }

    /**
     * Validates and saves an {@link OutboxEvent} within {@code session}'s active transaction —
     * the caller is responsible for starting and committing (or aborting) that transaction
     * themselves, alongside their own business write against the same MongoDB deployment.
     *
     * @param event   the event to enqueue; same validation rules as {@code OutboxService.publish}
     * @param session the caller's own session, with an active transaction
     * @throws IllegalArgumentException if any required field on {@code event} is null or blank,
     *         or if {@code event} was built with a {@code status} other than {@code PENDING} or
     *         a non-zero {@code retryCount}/non-null {@code publishedAt}
     * @throws io.github.damiangrudzien.cursus.core.spi.OutboxPersistenceException if the
     *         underlying save fails
     */
    public void publish(OutboxEvent event, ClientSession session) {
        OutboxEventPreparer.validate(event);
        log.debugf("Saving outbox event: type=%s, aggregateType=%s, aggregateId=%s",
                event.getEventType(), event.getAggregateType(), event.getAggregateId());
        repository.saveWithSession(OutboxEventPreparer.encode(event, payloadTransformer), session);
        log.debugf("Outbox event saved: id=%s, type=%s", event.getId(), event.getEventType());
    }
}
