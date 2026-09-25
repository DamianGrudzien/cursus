package io.github.damiangrudzien.outbox.core.service;

import io.github.damiangrudzien.outbox.core.model.OutboxEvent;
import io.github.damiangrudzien.outbox.core.model.OutboxEventStatus;
import io.github.damiangrudzien.outbox.core.spi.OutboxPayloadTransformer;
import io.github.damiangrudzien.outbox.core.spi.OutboxRepository;
import jakarta.enterprise.context.ApplicationScoped;
import jakarta.enterprise.inject.Instance;
import jakarta.inject.Inject;
import jakarta.transaction.Transactional;
import lombok.extern.slf4j.Slf4j;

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
@Slf4j
@ApplicationScoped
public class OutboxService {

    private final OutboxRepository repository;
    private final Instance<OutboxPayloadTransformer> payloadTransformer;

    @Inject
    public OutboxService(OutboxRepository repository, Instance<OutboxPayloadTransformer> payloadTransformer) {
        this.repository = repository;
        this.payloadTransformer = payloadTransformer;
    }

    /**
     * Validates and saves an {@link OutboxEvent} to the outbox store within the caller's
     * active transaction. The event will be picked up and published asynchronously by the
     * {@link OutboxProcessor}'s polling job — this method never talks to the broker itself.
     *
     * @param event the event to enqueue; {@code eventType}, {@code aggregateType},
     *              {@code aggregateId} and {@code payload} must all be non-blank
     * @throws jakarta.transaction.TransactionalException if called without an active
     *         transaction (wrapping a {@link jakarta.transaction.TransactionRequiredException}
     *         as its cause) — annotate your calling method with {@code @Transactional}
     * @throws IllegalArgumentException if any required field on {@code event} is null or blank,
     *         or if {@code event} was built with a {@code status} other than {@code PENDING} or
     *         a non-zero {@code retryCount}/non-null {@code publishedAt} — {@code OutboxEvent}'s
     *         generated builder exposes every field, including ones only {@code OutboxProcessor}
     *         is supposed to set as an event moves through its lifecycle; publishing an event
     *         built with, say, {@code status(PUBLISHED)} would persist a row that claims to have
     *         been delivered without ever actually reaching the broker
     * @throws io.github.damiangrudzien.outbox.core.spi.OutboxPersistenceException if the underlying
     *         {@link io.github.damiangrudzien.outbox.core.spi.OutboxRepository} fails to persist the event
     */
    @Transactional(Transactional.TxType.MANDATORY)
    public void publish(OutboxEvent event) {
        validate(event);
        log.debug("Saving outbox event: type={}, aggregateType={}, aggregateId={}",
                event.getEventType(), event.getAggregateType(), event.getAggregateId());
        repository.save(encode(event));
        log.debug("Outbox event saved: id={}, type={}", event.getId(), event.getEventType());
    }

    // Applies the optional OutboxPayloadTransformer (e.g. encryption at rest) to a copy, after
    // validation has checked the plaintext payload. The caller's own event object is untouched.
    private OutboxEvent encode(OutboxEvent event) {
        if (payloadTransformer.isUnsatisfied()) return event;

        String encoded = payloadTransformer.get().encode(event);
        if (encoded == null || encoded.isBlank()) {
            throw new IllegalStateException("OutboxPayloadTransformer.encode() returned a null or blank payload "
                    + "for event " + event.getId() + " (type " + event.getEventType() + ")");
        }
        return event.withPayload(encoded);
    }

    /**
     * Fails fast on a required-but-blank field, rather than letting an incomplete event reach
     * the storage layer and surface as an opaque {@code SQLException} from a {@code NOT NULL}
     * column violation, far from where the mistake was actually made. Also fails fast on a
     * caller-supplied {@code status}/{@code retryCount}/{@code publishedAt} that isn't the
     * builder's own default: {@link OutboxEvent}'s generated builder exposes every field, but
     * only {@code OutboxProcessor}'s {@code markPublished}/{@code markFailed}/{@code markDead}
     * are supposed to ever set these — a caller passing e.g. {@code status(PUBLISHED)} would
     * silently persist a row claiming delivery that never happened.
     */
    private void validate(OutboxEvent event) {
        requireNonBlank(event.getEventType(), "eventType");
        requireNonBlank(event.getAggregateType(), "aggregateType");
        requireNonBlank(event.getAggregateId(), "aggregateId");
        requireNonBlank(event.getPayload(), "payload");

        if (event.getStatus() != OutboxEventStatus.PENDING) {
            throw new IllegalArgumentException(
                    "OutboxEvent.status must be PENDING when published, but was: " + event.getStatus()
                            + " — only OutboxProcessor's mark*() methods are meant to change it");
        }
        if (event.getRetryCount() != 0) {
            throw new IllegalArgumentException(
                    "OutboxEvent.retryCount must be 0 when published, but was: " + event.getRetryCount());
        }
        if (event.getPublishedAt() != null) {
            throw new IllegalArgumentException("OutboxEvent.publishedAt must be null when published");
        }
    }

    private void requireNonBlank(String value, String fieldName) {
        if (value == null || value.isBlank()) {
            throw new IllegalArgumentException("OutboxEvent." + fieldName + " must not be null or blank");
        }
    }
}
