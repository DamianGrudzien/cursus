package io.github.damiangrudzien.cursus.core.spi;

import io.github.damiangrudzien.cursus.core.model.OutboxEvent;

import java.util.concurrent.CompletableFuture;

/**
 * SPI for delivering {@link OutboxEvent}s to a message broker.
 * <p>
 * Implementations are CDI beans. The built-in ones are {@code KafkaOutboxEventPublisher} and
 * {@code RabbitmqOutboxEventPublisher}, one of them active, selected by
 * {@code quarkus.cursus.publisher.type} at build time. To add a broker, implement this interface in
 * a bean annotated {@code @Alternative @Priority(1)}.
 */
public interface OutboxEventPublisher {

    /**
     * Publishes the event and blocks until the broker acknowledges it or the attempt fails.
     * <p>
     * A publisher implementing only this method sends one event at a time, on the scheduler thread.
     * {@code quarkus.cursus.publish.timeout} can't interrupt a running call, so bound it with the
     * broker client's own timeouts, well below the lease duration: an event still being sent when
     * its lease expires is published a second time by another instance.
     *
     * @param event the event to publish
     * @throws OutboxPublishException if publishing fails
     */
    void publish(OutboxEvent event);

    /**
     * Publishes the event without blocking. This is the method {@code OutboxProcessor} calls.
     * <p>
     * The default implementation runs {@link #publish(OutboxEvent)}. Override it for a broker
     * client with an asynchronous send, so that events of different aggregates are in flight at the
     * same time. Report a failure through the returned future rather than by throwing.
     *
     * @param event the event to publish
     * @return a future completed once the broker acknowledges the event, or completed
     *         exceptionally, ideally with an {@link OutboxPublishException}, if delivery fails
     */
    default CompletableFuture<Void> publishAsync(OutboxEvent event) {
        try {
            this.publish(event);
            return CompletableFuture.completedFuture(null);
        } catch (RuntimeException e) {
            return CompletableFuture.failedFuture(e);
        }
    }
}
