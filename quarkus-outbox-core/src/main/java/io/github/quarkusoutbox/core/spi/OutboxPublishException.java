package io.github.quarkusoutbox.core.spi;

/**
 * Thrown when an {@link OutboxEventPublisher} fails to deliver an event to the broker.
 */
public class OutboxPublishException extends RuntimeException {

    public OutboxPublishException(String message) {
        super(message);
    }

    public OutboxPublishException(String message, Throwable cause) {
        super(message, cause);
    }
}
