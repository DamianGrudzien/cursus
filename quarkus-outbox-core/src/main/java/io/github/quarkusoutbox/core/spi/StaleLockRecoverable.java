package io.github.quarkusoutbox.core.spi;

/**
 * Optional SPI implemented by repositories that support lease-based locking.
 * <p>
 * When a repository implements this interface, {@code OutboxProcessor} will call
 * {@link #recoverStaleLocks()} at the start of each polling cycle to reset any
 * events stuck in {@code PROCESSING} status due to a crashed or timed-out instance.
 * <p>
 * Provided implementations:
 * <ul>
 *   <li>{@code JdbcOutboxRepository}</li>
 *   <li>{@code MongoOutboxRepository}</li>
 * </ul>
 * Custom repositories that don't use leases do not need to implement this interface.
 */
public interface StaleLockRecoverable {

    /**
     * Finds all events stuck in {@code PROCESSING} whose lease ({@code locked_until})
     * has expired and resets them to {@code PENDING} so they can be retried.
     *
     * @return number of events recovered
     */
    long recoverStaleLocks();
}
