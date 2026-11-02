package io.github.damiangrudzien.cursus.core.spi;

/**
 * A storage operation of an {@link OutboxRepository} failed. It propagates, so that the surrounding
 * transaction rolls back instead of leaving the outbox inconsistent.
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
     * Whether the operation lost a race with a concurrent transaction, such as a deadlock between
     * two instances claiming on MySQL, and was rolled back without changing anything. Trying again
     * is expected to succeed, so {@code OutboxProcessor} just skips the cycle.
     *
     * @return {@code true} for such a transient conflict
     */
    public boolean isTransientConflict() {
        return transientConflict;
    }
}
