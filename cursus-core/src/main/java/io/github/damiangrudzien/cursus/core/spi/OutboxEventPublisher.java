package io.github.damiangrudzien.cursus.core.spi;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;

import java.util.concurrent.CompletableFuture;

/**
 * SPI for delivering {@link OutboxEvent} instances to a message broker.
 * <p>
 * Implementations must be CDI beans (e.g. {@code @ApplicationScoped}).
 * Provided implementations:
 * <ul>
 *   <li>{@code KafkaOutboxEventPublisher} — publishes to Apache Kafka</li>
 *   <li>{@code RabbitmqOutboxEventPublisher} — publishes to RabbitMQ, with publisher confirms</li>
 * </ul>
 * One of them is active, chosen by {@code quarkus.cursus.publisher.type} at build time.
 * Implement this interface to add support for other brokers (SQS, Pulsar, etc.). Called once
 * per claimed event, per polling cycle, by {@code OutboxProcessor} — see
 * {@link #publishAsync(OutboxEvent)} for the method it actually invokes.
 */
public interface OutboxEventPublisher {

    /**
     * Publishes the event to the message broker synchronously, blocking the calling thread
     * until delivery is acknowledged or fails.
     * <p>
     * The default {@link #publishAsync(OutboxEvent)} delegates to this method, so a minimal
     * implementation only needs to provide this one. Such a publisher sends one event at a time,
     * on the scheduler thread: a cycle's sends run one after another, and
     * {@code quarkus.cursus.publish.timeout} cannot interrupt a call already running — bound each
     * call yourself (the broker client's own timeouts), well below the lease duration, or an
     * event still being sent can be reclaimed and published a second time by another instance.
     * Implementations must throw a runtime
     * exception — ideally {@link OutboxPublishException} — on failure rather than swallowing it,
     * so {@code OutboxProcessor} can record the failure and drive its retry/DEAD-lettering logic.
     *
     * @param event the event to publish
     * @throws OutboxPublishException if publishing fails
     */
    void publish(OutboxEvent event);

    /**
     * Returns a human-readable name for this publisher (used in logs).
     */
    default String publisherName() {
        return getClass().getSimpleName();
    }

    /**
     * Publishes the event to the message broker asynchronously. This is the method
     * {@code OutboxProcessor} actually calls for every claimed event.
     * <p>
     * The default implementation calls {@link #publish(OutboxEvent)} synchronously and wraps its
     * outcome in an already-completed (or already-failed) future — implementations backed by a
     * broker client with a native async send API (like {@code KafkaProducer}) should override
     * this method directly, so that the events of different aggregates are in flight at the same
     * time instead of being sent one by one. A failure must be reported by
     * completing the returned future exceptionally, not by throwing synchronously; throwing
     * synchronously is tolerated ({@code OutboxProcessor} catches it and treats it the same as an
     * exceptionally-completed future) but bypasses the fire-and-forget async path this method
     * exists for.
     *
     * @param event the event to publish
     * @return a future that completes normally once the broker acknowledges the event, or
     *         exceptionally (ideally with an {@link OutboxPublishException}) if delivery fails
     */
    default CompletableFuture<Void> publishAsync(OutboxEvent event) {
        try {
            this.publish(event);
            return CompletableFuture.completedFuture(null);
        } catch (RuntimeException e) {
            CompletableFuture<Void> failed = new CompletableFuture<>();
            failed.completeExceptionally(e);
            return failed;
        }
    }
}
