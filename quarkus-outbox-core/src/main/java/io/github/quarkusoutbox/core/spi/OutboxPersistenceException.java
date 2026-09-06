package io.github.quarkusoutbox.core.spi;

/**
 * Thrown when an {@link OutboxRepository} fails to persist, load, or update an
 * {@link io.github.quarkusoutbox.core.model.OutboxEvent}.
 */
public class OutboxPersistenceException extends RuntimeException {

    public OutboxPersistenceException(String message) {
        super(message);
    }

    public OutboxPersistenceException(String message, Throwable cause) {
        super(message, cause);
    }
}
