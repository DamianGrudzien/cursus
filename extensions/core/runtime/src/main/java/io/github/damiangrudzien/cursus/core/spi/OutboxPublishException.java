package io.github.damiangrudzien.cursus.core.spi;

/**
 * Thrown by an {@link OutboxEventPublisher} when it fails to deliver an
 * {@link io.github.damiangrudzien.cursus.core.model.OutboxEvent} to the broker.
 * <p>
 * Implementations should throw this either synchronously from
 * {@link OutboxEventPublisher#publish(io.github.damiangrudzien.cursus.core.model.OutboxEvent)}, or
 * complete the {@link java.util.concurrent.CompletableFuture} returned by
 * {@link OutboxEventPublisher#publishAsync(io.github.damiangrudzien.cursus.core.model.OutboxEvent)}
 * exceptionally with it. {@code OutboxProcessor} treats either form the same way: the event is
 * marked {@code FAILED} (or {@code DEAD}, once retries are exhausted) with this exception's
 * message recorded as {@code lastError}. The built-in {@code KafkaOutboxEventPublisher} raises it
 * for a timed-out, interrupted, or failed {@code KafkaProducer} send, unwrapping the underlying
 * cause from Kafka's {@code ExecutionException} where available; {@code RabbitmqOutboxEventPublisher}
 * for an unreachable or blocking broker, a {@code basic.nack}, an unroutable (returned) message, or
 * a channel that closed before the confirm.
 */
public class OutboxPublishException extends RuntimeException {

    public OutboxPublishException(String message) {
        super(message);
    }

    public OutboxPublishException(String message, Throwable cause) {
        super(message, cause);
    }
}
