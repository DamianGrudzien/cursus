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
 * Primary entry point for application code to publish outbox events.
 * <p>
 * Events MUST be saved within an already-active transaction — the whole point of the
 * outbox pattern is that the business write and the outbox write commit or roll back
 * together. This method uses {@code Transactional.TxType.MANDATORY}: if you call it
 * without an active transaction, Quarkus's Narayana interceptor throws immediately —
 * as {@code jakarta.transaction.TransactionalException} wrapping a
 * {@code jakarta.transaction.TransactionRequiredException} as its cause, not the bare
 * {@code TransactionRequiredException} the JTA spec describes for {@code MANDATORY} — rather
 * than silently opening its own transaction (which would decouple the outbox row from your
 * business write and silently break the atomicity guarantee).
 *
 * <pre>
 * // Usage example in a business service:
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
     * Validates and saves an {@link OutboxEvent} to the outbox store within the caller's
     * active transaction. The event will be picked up and published asynchronously by the
     * {@code OutboxProcessor}'s polling job — this method never talks to the broker itself.
     *
     * @param event the event to enqueue; {@code eventType}, {@code aggregateType},
     *              {@code aggregateId} and {@code payload} must all be non-blank
     * @throws jakarta.transaction.TransactionalException if called without an active
     *         transaction (wrapping a {@link jakarta.transaction.TransactionRequiredException}
     *         as its cause) — annotate your calling method with {@code @Transactional}
     * @throws IllegalArgumentException if any required field on {@code event} is null or blank,
     *         or if {@code event} was built with a {@code status} other than {@code PENDING} or
     *         a non-zero {@code retryCount}/non-null {@code publishedAt} — {@code OutboxEvent}'s
     *         builder exposes every field, including ones only {@code OutboxProcessor}
     *         is supposed to set as an event moves through its lifecycle; publishing an event
     *         built with, say, {@code status(PUBLISHED)} would persist a row that claims to have
     *         been delivered without ever actually reaching the broker
     * @throws io.github.damiangrudzien.cursus.core.spi.OutboxPersistenceException if the underlying
     *         {@link io.github.damiangrudzien.cursus.core.spi.OutboxRepository} fails to persist the event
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
