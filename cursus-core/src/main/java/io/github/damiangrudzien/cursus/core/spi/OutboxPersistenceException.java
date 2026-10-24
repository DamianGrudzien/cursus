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

    private final boolean transientConflict;

    public OutboxPersistenceException(String message) {
        this(message, null, false);
    }

    public OutboxPersistenceException(String message, Throwable cause) {
        this(message, cause, false);
    }

    /**
     * @param transientConflict see {@link #isTransientConflict()}
     */
    public OutboxPersistenceException(String message, Throwable cause, boolean transientConflict) {
        super(message, cause);
        this.transientConflict = transientConflict;
    }

    /**
     * Whether the operation lost a race with a concurrent transaction - a deadlock or a
     * serialization failure, e.g. two instances claiming at the same moment on MySQL/MariaDB -
     * and was rolled back without changing anything, so the same operation is expected to succeed
     * when it is simply tried again. {@code OutboxProcessor} then skips the cycle with a one-line
     * warning instead of failing the scheduled run.
     *
     * @return {@code true} for such a transient conflict, {@code false} for any other failure
     */
    public boolean isTransientConflict() {
        return transientConflict;
    }
}
