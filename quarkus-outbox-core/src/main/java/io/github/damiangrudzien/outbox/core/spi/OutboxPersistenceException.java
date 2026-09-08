package io.github.damiangrudzien.outbox.core.spi;

/**
 * Thrown by an {@link OutboxRepository} when a storage operation — saving, claiming, updating, or
 * deleting {@link io.github.damiangrudzien.outbox.core.model.OutboxEvent} rows — fails.
 * <p>
 * The built-in {@code JdbcOutboxRepository} wraps every {@code SQLException} it encounters
 * (insert, update, delete, claim, or table-creation failures) in this exception. Since
 * {@link OutboxRepository#save(io.github.damiangrudzien.outbox.core.model.OutboxEvent)} and the methods
 * called from {@code OutboxProcessor}'s scheduled jobs all run inside an active JTA transaction,
 * letting this exception propagate is deliberate: it forces that transaction to roll back instead
 * of silently leaving the outbox table in an inconsistent state.
 */
public class OutboxPersistenceException extends RuntimeException {

    public OutboxPersistenceException(String message) {
        super(message);
    }

    public OutboxPersistenceException(String message, Throwable cause) {
        super(message, cause);
    }
}
