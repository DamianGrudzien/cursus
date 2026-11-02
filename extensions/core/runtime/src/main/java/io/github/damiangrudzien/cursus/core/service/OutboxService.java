package io.github.damiangrudzien.cursus.core.service;

import io.github.damiangrudzien.cursus.core.internal.OutboxEventPreparer;
import io.github.damiangrudzien.cursus.core.internal.tracing.OutboxTracing;
import io.github.damiangrudzien.cursus.core.model.OutboxEvent;
import io.github.damiangrudzien.cursus.core.spi.OutboxPayloadTransformer;
import io.github.damiangrudzien.cursus.core.spi.OutboxRepository;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import org.jboss.logging.Logger;

/**
 * Entry point for application code to publish outbox events.
 * <p>
 * An event must be saved in the transaction of the business write, so that the two commit or roll
 * back together. {@link #publish} therefore requires an active transaction and throws without one,
 * rather than open its own and silently lose that guarantee.
 * <p>
 * Delivery is at least once, so consumers must be idempotent: deduplicate on the event id. The
 * events of one aggregate arrive in order only if the transactions publishing them don't run
 * concurrently, e.g. because they lock the aggregate's row.
 *
 * <pre>
 * {@code
 * @Inject OutboxService outboxService;
 *
 * @Transactional
 * public void createOrder(Order order) {
 *     orderRepository.persist(order);
 *
 *     outboxService.publish(OutboxEvent.builder()
 *         .eventType("OrderCreated")
 *         .aggregateType("Order")
 *         .aggregateId(order.getId().toString())
 *         .payload(jsonSerializer.serialize(order))
 *         .build());
 * }
 * }
 * </pre>
 */
@ApplicationScoped
public class OutboxService {

    private static final Logger log = Logger.getLogger(OutboxService.class);

    private final OutboxRepository repository;
    private final Instance<OutboxPayloadTransformer> payloadTransformer;
    private final OutboxTracing tracing;

    // Package-private: the bean's dependencies are not API (CDI needs no public constructor).
    @Inject
    OutboxService(OutboxRepository repository, Instance<OutboxPayloadTransformer> payloadTransformer,
                  OutboxTracing tracing) {
        this.repository = repository;
        this.payloadTransformer = payloadTransformer;
        this.tracing = tracing;
    }

    // For the tests: without tracing.
    OutboxService(OutboxRepository repository, Instance<OutboxPayloadTransformer> payloadTransformer) {
        this(repository, payloadTransformer, OutboxTracing.NOOP);
    }

    /**
     * Saves an event in the caller's transaction. It is published asynchronously after the
     * transaction commits; this method never talks to the broker.
     *
     * @param event a new event; {@code eventType}, {@code aggregateType}, {@code aggregateId} and
     *              {@code payload} must not be blank
     * @throws jakarta.transaction.TransactionalException if no transaction is active, with a
     *         {@link jakarta.transaction.TransactionRequiredException} as its cause
     * @throws IllegalArgumentException if a required field is blank, or the event sets a lifecycle
     *         field such as a {@code status} other than {@code PENDING}
     * @throws io.github.damiangrudzien.cursus.core.spi.OutboxPersistenceException if the event
     *         could not be saved
     */
    @Transactional(Transactional.TxType.MANDATORY)
    public void publish(OutboxEvent event) {
        OutboxEventPreparer.validate(event);
        log.debugf("Saving outbox event: type=%s, aggregateType=%s, aggregateId=%s",
                event.getEventType(), event.getAggregateType(), event.getAggregateId());
        repository.save(OutboxEventPreparer.encode(tracing.capture(event), payloadTransformer));
        log.debugf("Outbox event saved: id=%s, type=%s", event.getId(), event.getEventType());
    }
}
