package io.github.damiangrudzien.cursus.core.spi;

/**
 * Optional SPI of a repository that can report backlog statistics, implemented by the built-in ones.
 * It feeds the {@code cursus.backlog.*} gauges on the {@code quarkus.cursus.metrics.stats-interval}
 * schedule; without it, they stay at zero.
 */
public interface OutboxStatsProvider {

    /**
     * @return a point-in-time snapshot of the current backlog
     */
    OutboxBacklogStats currentBacklogStats();
}
