package io.github.damiangrudzien.cursus.core.internal;

/**
 * Outbox event headers could not be serialized.
 */
public class OutboxSerializationException extends RuntimeException {

    public OutboxSerializationException(String message, Throwable cause) {
        super(message, cause);
    }
}
