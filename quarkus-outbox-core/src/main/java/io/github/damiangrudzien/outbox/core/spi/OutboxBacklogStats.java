package io.github.damiangrudzien.outbox.core.spi;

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
 */
public record OutboxBacklogStats(long pendingCount, long failedCount, long deadCount,
                                 long oldestPendingAgeSeconds) {

    public static final OutboxBacklogStats EMPTY = new OutboxBacklogStats(0, 0, 0, 0);
}
