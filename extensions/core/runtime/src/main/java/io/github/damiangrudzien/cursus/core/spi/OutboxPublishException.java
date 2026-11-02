package io.github.damiangrudzien.cursus.core.spi;

/**
 * An {@link OutboxEventPublisher} failed to deliver an event: thrown from {@code publish}, or
 * completing the future of {@code publishAsync}. Its message becomes the event's {@code lastError}.
 */
public class OutboxPublishException extends RuntimeException {

    public OutboxPublishException(String message) {
        super(message);
    }

    public OutboxPublishException(String message, Throwable cause) {
        super(message, cause);
    }
}
