package io.github.damiangrudzien.cursus.core.spi;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;

/**
 * Optional SPI for transforming an event's payload between how the application hands it over
 * and how it sits in the outbox table — typically encryption at rest, since the outbox table
 * otherwise holds every payload in plaintext, often for days (PUBLISHED retention) and
 * indefinitely for DEAD events.
 * <p>
 * Register at most one CDI bean implementing this interface; if there is none, payloads are
 * stored and published unchanged. The two directions:
 * <ul>
 *   <li>{@link #encode} — called by {@code OutboxService.publish()} (and
 *       {@code MongoOutboxService.publish()}), inside the caller's transaction, before the event
 *       is stored. The caller's own {@code OutboxEvent} object
 *       is not modified; the repository receives a copy with the encoded payload.</li>
 *   <li>{@link #decode} — called by {@code OutboxProcessor} right before an event is handed to
 *       the {@link OutboxEventPublisher}, which receives a copy with the decoded payload. If
 *       {@code decode} throws (a missing key, a corrupted value), that publish attempt fails
 *       like any other: the event goes FAILED and is retried, then DEAD — its payload is never
 *       sent in a half-decoded state. Return the stored payload unchanged to publish it as stored
 *       (e.g. when consumers decrypt end to end).</li>
 * </ul>
 * Everything else sees the stored (encoded) form: {@code OutboxDeadEvent} observers,
 * {@code OutboxAdministration.findByStatus}, and anyone reading the table directly. Only the
 * payload is transformed — {@code headers} are stored as given, so don't put secrets there.
 * Implementations must be thread-safe; {@code decode} runs on the scheduler thread for every
 * published event, so keep it cheap.
 */
public interface OutboxPayloadTransformer {

    /**
     * @param event the event as the application built it (plaintext payload)
     * @return the payload to store; must not be {@code null} or blank
     */
    String encode(OutboxEvent event);

    /**
     * @param storedEvent the event as stored (payload as returned by {@link #encode})
     * @return the payload to hand to the publisher
     */
    String decode(OutboxEvent storedEvent);
}
