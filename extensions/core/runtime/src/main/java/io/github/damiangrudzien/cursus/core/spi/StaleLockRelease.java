package io.github.damiangrudzien.cursus.core.spi;

/**
 * Optional SPI of a repository with leases, implemented by the built-in ones: on graceful shutdown
 * it releases this instance's own leases, so that other instances needn't wait for them to expire.
 * See {@link StaleLockRecoverable} for crash recovery.
 */
public interface StaleLockRelease {

    /**
     * Resets the {@code PROCESSING} events leased by this instance to {@code PENDING}.
     *
     * @return number of events released
     */
    long releaseStaleLocks();
}
