package io.github.damiangrudzien.cursus.core.spi;

/**
 * Optional SPI implemented by repositories that can cheaply report backlog statistics.
 * <p>
 * {@code OutboxProcessor} looks this up via CDI {@code Instance<OutboxStatsProvider>} and calls
 * {@link #currentBacklogStats()} on its own schedule ({@code quarkus.cursus.metrics.stats-interval},
 * default 30s — deliberately decoupled from {@code quarkus.cursus.polling.interval}, since this is a
 * {@code GROUP BY} scan of the table (an aggregation on MongoDB) and doesn't need to run on every
 * claim cycle) to refresh the
 * {@code cursus.backlog.*} gauges exposed by {@code OutboxMetrics}. If no bean satisfies it, the
 * refresh is a no-op rather than an error, since not every storage backend can answer this
 * cheaply.
 * <p>
 * Provided implementations:
 * <ul>
 *   <li>{@code JdbcOutboxRepository}</li>
 *   <li>{@code MongoOutboxRepository}</li>
 * </ul>
 */
public interface OutboxStatsProvider {

    /**
     * @return a point-in-time snapshot of the current backlog
     */
    OutboxBacklogStats currentBacklogStats();
}
