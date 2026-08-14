package io.github.quarkusoutbox.core.serialization;

/**
 * Thrown when serialization or deserialization of outbox event data fails.
 */
public class OutboxSerializationException extends RuntimeException {

    public OutboxSerializationException(String message, Throwable cause) {
        super(message, cause);
    }
}
