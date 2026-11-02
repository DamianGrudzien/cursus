package io.github.damiangrudzien.cursus.core.spi;

/**
 * A snapshot of the outbox backlog.
 *
 * @param pendingCount            number of {@code PENDING} events
 * @param failedCount             number of {@code FAILED} events
 * @param deadCount               number of {@code DEAD} events
 * @param oldestPendingAgeSeconds age of the oldest {@code PENDING} event, {@code 0} if there are
 *                                none: the number to alert on, because it grows even when nothing
 *                                is failing
 * @param blockedAggregates       number of aggregates with {@code PENDING} events behind a
 *                                {@code FAILED} event, or a {@code DEAD} one with
 *                                {@code quarkus.cursus.ordering.dead-blocks-aggregate}
 * @param blockedPendingCount     number of {@code PENDING} events of those aggregates
 */
public record OutboxBacklogStats(long pendingCount, long failedCount, long deadCount,
                                 long oldestPendingAgeSeconds, long blockedAggregates,
                                 long blockedPendingCount) {

    public static final OutboxBacklogStats EMPTY = new OutboxBacklogStats(0, 0, 0, 0, 0, 0);

    /** For providers that don't compute the blocked-aggregate numbers (reported as {@code 0}). */
    public OutboxBacklogStats(long pendingCount, long failedCount, long deadCount, long oldestPendingAgeSeconds) {
        this(pendingCount, failedCount, deadCount, oldestPendingAgeSeconds, 0, 0);
    }
}
