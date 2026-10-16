package io.github.damiangrudzien.cursus.core.spi;

/**
 * Thrown by an {@link OutboxRepository} when a storage operation — saving, claiming, updating, or
 * deleting {@link io.github.damiangrudzien.cursus.core.model.OutboxEvent} rows — fails.
 * <p>
 * The built-in repositories wrap every storage failure in this exception: {@code SQLException}s
 * in {@code JdbcOutboxRepository} (insert, update, delete, claim, or table-creation failures), and
 * driver exceptions in {@code MongoOutboxRepository}. Letting it propagate is deliberate: every
 * write runs inside a transaction — the caller's for
 * {@link OutboxRepository#save(io.github.damiangrudzien.cursus.core.model.OutboxEvent)} (JTA for
 * JDBC, the caller's {@code ClientSession} for MongoDB), the processor's own for the scheduled
 * jobs — and the exception makes that transaction roll back instead of silently leaving the
 * outbox in an inconsistent state.
 */
public class OutboxPersistenceException extends RuntimeException {

    public OutboxPersistenceException(String message) {
        super(message);
    }

    public OutboxPersistenceException(String message, Throwable cause) {
        super(message, cause);
    }
}
