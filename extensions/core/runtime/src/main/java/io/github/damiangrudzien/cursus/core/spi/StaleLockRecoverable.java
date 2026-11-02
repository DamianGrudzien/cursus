package io.github.damiangrudzien.cursus.core.spi;

/**
 * Optional SPI of a repository with leases, implemented by the built-in ones: crash recovery. It
 * runs at the start of every cycle and reclaims expired leases of any instance. See
 * {@link StaleLockRelease} for the graceful counterpart.
 */
public interface StaleLockRecoverable {

    /**
     * Resets {@code PROCESSING} events whose lease has expired to {@code PENDING}.
     *
     * @return number of events recovered
     */
    long recoverStaleLocks();
}
