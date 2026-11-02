package io.github.damiangrudzien.cursus.core.spi;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;

/**
 * Optional SPI for transforming a payload between the application's form and the stored one,
 * typically to encrypt it at rest.
 * <p>
 * Register at most one CDI bean implementing this interface; without one, payloads are stored and
 * published unchanged. Implementations must be thread-safe, and {@code decode} runs on the
 * scheduler thread for every published event, so keep it cheap.
 * <ul>
 *   <li>{@link #encode} runs in {@code publish()}, inside the caller's transaction. The caller's
 *       event is not modified; the repository receives an encoded copy.</li>
 *   <li>{@link #decode} runs right before an event is handed to the
 *       {@link OutboxEventPublisher}, which receives a decoded copy. If it throws, the publish
 *       attempt fails like any other. Return the stored payload to publish it as stored, e.g. when
 *       consumers decrypt end to end.</li>
 * </ul>
 * Everything else sees the stored form: {@code OutboxDeadEvent} observers,
 * {@code OutboxAdministration.findByStatus} and the table itself. Headers are not transformed, so
 * don't put secrets there.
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
