package io.github.damiangrudzien.cursus.core.spi;

/**
 * A point-in-time snapshot of the outbox table's backlog, returned by
 * {@link OutboxStatsProvider#currentBacklogStats()}.
 *
 * @param pendingCount            number of {@code PENDING} events awaiting their first publish
 *                                attempt
 * @param failedCount             number of {@code FAILED} events awaiting a retry
 * @param deadCount               number of {@code DEAD} events requiring manual intervention
 * @param oldestPendingAgeSeconds age in seconds of the oldest {@code PENDING} event
 *                                ({@code now - createdAt}), or {@code 0} if there are none —
 *                                the single most useful number for alerting on a stalled/backed-up
 *                                outbox, since the event counters alone stay quiet as long as
 *                                nothing is failing outright, even while a backlog grows unbounded
 * @param blockedAggregates       number of aggregates that have {@code PENDING} events waiting
 *                                behind a {@code FAILED} event of the same aggregate (or a
 *                                {@code DEAD} one, with
 *                                {@code quarkus.cursus.ordering.dead-blocks-aggregate}), i.e.
 *                                aggregates the ordering guarantee is currently holding back
 * @param blockedPendingCount     number of {@code PENDING} events in those aggregates — how much
 *                                of {@code pendingCount} can't move until a retry succeeds or an
 *                                operator requeues a DEAD event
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
