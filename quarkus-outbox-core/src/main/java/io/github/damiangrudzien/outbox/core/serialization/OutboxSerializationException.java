package io.github.damiangrudzien.outbox.core.serialization;

/**
 * Thrown when serialization of outbox event data fails.
 * <p>
 * Currently only raised by {@link OutboxHeadersSerializer#serialize(java.util.Map)} when
 * Jackson fails to write the headers map as JSON. Deserialization failures do not throw this
 * exception — {@link OutboxHeadersSerializer#deserialize(String)} reads an unparseable value as an
 * empty map rather than failing the read.
 */
public class OutboxSerializationException extends RuntimeException {

    public OutboxSerializationException(String message, Throwable cause) {
        super(message, cause);
    }
}
