package io.github.damiangrudzien.outbox.core.spi;

/**
 * Optional SPI implemented by repositories that support lease-based locking.
 * <p>
 * {@code OutboxProcessor} looks this up via CDI {@code Instance<StaleLockRelease>} and calls
 * {@link #releaseStaleLocks()} exactly once, on graceful shutdown ({@code @Shutdown}); if no bean
 * satisfies it, this is a no-op rather than an error, since not every storage backend uses
 * lease-based locking.
 * <p>
 * Provided implementations:
 * <ul>
 *   <li>{@code JdbcOutboxRepository}</li>
 *   <li>{@code MongoOutboxRepository}</li>
 * </ul>
 * Custom repositories that don't use leases do not need to implement this interface. Unlike
 * {@link StaleLockRecoverable}, which reclaims leases that have already expired regardless of
 * which instance held them, this releases only <em>this</em> instance's own currently-held,
 * not-yet-expired leases immediately at shutdown, so another instance doesn't have to wait out
 * the full lease duration before it can pick up work this instance was still holding.
 */
public interface StaleLockRelease {

    /**
     * Finds all events in {@code PROCESSING} status whose lease is held by this instance
     * ({@code locked_by} matching this instance's own id, in the JDBC table's terms) and resets them to {@code PENDING} so
     * any instance — including a different one — can claim and retry them.
     *
     * @return number of events released
     */
    long releaseStaleLocks();
}
