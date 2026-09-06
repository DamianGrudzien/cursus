package io.github.quarkusoutbox.core.spi;

/**
 * Optional SPI implemented by repositories that support lease-based locking.
 * <p>
 * When a repository implements this interface, {@code OutboxProcessor} will call
 * {@link #releaseStaleLocks()} at the shutdown of the application, so when
 * events are in {@code PROCESSING} status they will be changed to {@code PENDING} only for this instance.
 * <p>
 * Provided implementations:
 * <ul>
 *   <li>{@code JdbcOutboxRepository}</li>
 * </ul>
 * Custom repositories that don't use leases do not need to implement this interface.
 */
public interface StaleLockRelease {
    /**
     * Finds all events with status {@code PROCESSING} for this module id and
     * resets them to {@code PENDING} so they can be retried by different instance.
     * @return number of events released.
     */
    long releaseStaleLocks();
}
