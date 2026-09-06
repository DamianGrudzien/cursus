package io.github.quarkusoutbox.core.spi;

import io.github.quarkusoutbox.core.model.OutboxEvent;

import java.util.concurrent.CompletableFuture;

/**
 * SPI for publishing {@link OutboxEvent} instances to a message broker.
 * <p>
 * Implementations must be CDI beans.
 * Provided implementations:
 * <ul>
 *   <li>{@code KafkaOutboxEventPublisher} — publishes to Apache Kafka</li>
 * </ul>
 * Implement this interface to add support for other brokers (RabbitMQ, SQS, etc.).
 */
public interface OutboxEventPublisher {

    /**
     * Publishes the event to the message broker.
     * <p>
     * Implementations should throw a runtime exception on failure so the
     * {@link OutboxProcessor} can handle retries correctly.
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
     * Publishes the event to the message broker asynchronously.
     * <p>
     * Implementation should properly handle the async events.
     *
     * @param event the event to publish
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
