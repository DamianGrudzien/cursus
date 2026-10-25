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
 * Prefer {@code withTransaction} over {@code startTransaction()}/{@code commitTransaction()}: it
 * retries the transaction on a {@code TransientTransactionError}, which two concurrent
 * transactions publishing for the same aggregate produce by design — the second one waits for the
 * first, which keeps the aggregate's events in commit order (see {@code MongoOutboxRepository}).
 * With manual transactions, retry such an error yourself.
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
     * Validates and saves an {@link OutboxEvent} within {@code session}'s active transaction —
     * the caller is responsible for starting and committing (or aborting) that transaction
     * themselves, alongside their own business write against the same MongoDB deployment.
     *
     * @param event   the event to enqueue; same validation rules as {@code OutboxService.publish}
     * @param session the caller's own session, with an active transaction
     * @throws IllegalArgumentException if any required field on {@code event} is null or blank,
     *         or if {@code event} was built with a {@code status} other than {@code PENDING} or
     *         a non-zero {@code retryCount}/non-null {@code publishedAt}
     * @throws IllegalStateException if {@code session} has no active transaction — the event
     *         would be saved on its own, not atomically with the business write (the counterpart
     *         of {@code OutboxService.publish}'s {@code @Transactional(MANDATORY)})
     * @throws com.mongodb.MongoException labelled {@code TransientTransactionError}, unwrapped,
     *         so that {@code withTransaction} can retry it (e.g. a concurrent transaction
     *         publishing for the same aggregate)
     * @throws io.github.damiangrudzien.cursus.core.spi.OutboxPersistenceException if the
     *         underlying save fails otherwise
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
