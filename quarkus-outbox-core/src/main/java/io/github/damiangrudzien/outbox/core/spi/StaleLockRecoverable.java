package io.github.damiangrudzien.outbox.core.spi;

/**
 * Optional SPI implemented by repositories that support lease-based locking.
 * <p>
 * {@code OutboxProcessor} looks this up via CDI {@code Instance<StaleLockRecoverable>} and calls
 * {@link #recoverStaleLocks()} at the start of every polling cycle, before claiming new work; if
 * no bean satisfies it, the step is a no-op rather than an error, since not every storage backend
 * uses lease-based locking.
 * <p>
 * Provided implementations:
 * <ul>
 *   <li>{@code JdbcOutboxRepository}</li>
 *   <li>{@code MongoOutboxRepository}</li>
 * </ul>
 * Custom repositories that don't use leases do not need to implement this interface. This is
 * crash recovery: it reclaims leases belonging to <em>any</em> instance — including instances
 * that crashed or were killed without a graceful shutdown — whose lease has already expired. It
 * is complementary to, not a substitute for, {@link StaleLockRelease}, which releases only this
 * instance's own in-flight leases on graceful shutdown, before they expire.
 */
public interface StaleLockRecoverable {

    /**
     * Finds all events stuck in {@code PROCESSING} whose lease ({@code locked_until}) has
     * already expired — regardless of which instance ({@code locked_by}) holds it — and resets
     * them to {@code PENDING} so any instance can reclaim and retry them.
     *
     * @return number of events recovered
     */
    long recoverStaleLocks();
}
