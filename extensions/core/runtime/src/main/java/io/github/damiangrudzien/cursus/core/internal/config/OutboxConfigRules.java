package io.github.damiangrudzien.cursus.core.internal.config;

import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.quarkus.runtime.configuration.DurationConverter;

import java.time.Duration;

/**
 * The storage-agnostic {@link OutboxConfig} rules, checked at build time against the config sources
 * visible then, and again at startup against the real values. Each check throws
 * {@link IllegalStateException} naming the property. They take plain values because
 * {@code OutboxConfig}, a runtime mapping, isn't available at build time.
 */
public final class OutboxConfigRules {

    /** {@code quarkus.cursus.publish.timeout}'s default: the mapping's, and the build-time checks'. */
    public static final String DEFAULT_PUBLISH_TIMEOUT = "PT10S";

    /** The lease-based storages' {@code lease-duration} default: the mappings', and the build-time checks'. */
    public static final String DEFAULT_LEASE_DURATION = "PT30S";

    private OutboxConfigRules() {
    }

    /** Runs every rule against the runtime mapping. */
    public static void validate(OutboxConfig config) {
        checkBatchSize(config.polling().batchSize());
        checkMaxEventsPerAggregate(config.ordering().maxEventsPerAggregate());
        checkMaxAttempts(config.retry().maxAttempts());
        checkRetryBaseDelay(config.retry().baseDelay());
        checkRetryMaxDelay(config.retry().maxDelay(), config.retry().baseDelay());
        checkRetention(config.cleanup().retention());
        checkDeadRetention(config.cleanup().deadRetention());
        checkCleanupBatchSize(config.cleanup().batchSize());
        checkPollingInterval(config.polling().interval());
        checkStatsInterval(config.metrics().statsInterval());
        checkDrainMaxDuration(config.polling().drainMaxDuration());
        checkPublishTimeout(config.publish().timeout());
        checkHealthMaxOldestPendingAge(config.health().maxOldestPendingAge().orElse(null));
        checkHealthMaxDead(config.health().maxDead().orElse(null));
    }

    /**
     * Upper bound of {@code quarkus.cursus.polling.batch-size}: a claim binds the ids of a batch as
     * statement parameters, and PostgreSQL and MySQL take at most 65,535 of them.
     */
    public static final int MAX_BATCH_SIZE = 10_000;

    public static void checkBatchSize(int batchSize) {
        if (batchSize <= 0 || batchSize > MAX_BATCH_SIZE) {
            throw new IllegalStateException("quarkus.cursus.polling.batch-size must be between 1 and "
                    + MAX_BATCH_SIZE + ", but was: " + batchSize);
        }
    }

    /** Only a lower bound: the default would otherwise fail with a smaller batch size. */
    public static void checkMaxEventsPerAggregate(int maxEventsPerAggregate) {
        if (maxEventsPerAggregate < 1) {
            throw new IllegalStateException(
                    "quarkus.cursus.ordering.max-events-per-aggregate must be at least 1, but was: " + maxEventsPerAggregate);
        }
    }

    public static void checkMaxAttempts(int maxAttempts) {
        if (maxAttempts <= 0) {
            throw new IllegalStateException("quarkus.cursus.retry.max-attempts must be positive, but was: " + maxAttempts);
        }
    }

    /** Zero would retry on every cycle, burning through the attempts against a failing broker. */
    public static void checkRetryBaseDelay(Duration baseDelay) {
        if (baseDelay == null || baseDelay.isZero() || baseDelay.isNegative()) {
            throw new IllegalStateException("quarkus.cursus.retry.base-delay must be positive, but was: " + baseDelay);
        }
    }

    public static void checkRetryMaxDelay(Duration maxDelay, Duration baseDelay) {
        if (maxDelay == null || baseDelay != null && maxDelay.compareTo(baseDelay) < 0) {
            throw new IllegalStateException("quarkus.cursus.retry.max-delay (" + maxDelay
                    + ") must be at least quarkus.cursus.retry.base-delay (" + baseDelay + ")");
        }
    }

    public static void checkRetention(Duration retention) {
        if (retention == null || retention.isNegative()) {
            throw new IllegalStateException(
                    "quarkus.cursus.cleanup.retention must not be negative, but was: " + retention);
        }
    }

    public static void checkDeadRetention(Duration deadRetention) {
        if (deadRetention == null || deadRetention.isNegative()) {
            throw new IllegalStateException(
                    "quarkus.cursus.cleanup.dead-retention must not be negative, but was: " + deadRetention);
        }
    }

    /** The cleanup job loops until a batch comes back short, which zero never would. */
    public static void checkCleanupBatchSize(int cleanupBatchSize) {
        if (cleanupBatchSize <= 0) {
            throw new IllegalStateException(
                    "quarkus.cursus.cleanup.batch-size must be positive, but was: " + cleanupBatchSize);
        }
    }

    public static void checkPollingInterval(String pollingInterval) {
        checkInterval("quarkus.cursus.polling.interval", pollingInterval);
    }

    public static void checkStatsInterval(String statsInterval) {
        checkInterval("quarkus.cursus.metrics.stats-interval", statsInterval);
    }

    /**
     * A {@code @Scheduled(every)} value, parsed like a {@code Duration} ({@code PT5S} and {@code 5s}
     * both work).
     */
    private static void checkInterval(String property, String interval) {
        Duration parsed;
        try {
            parsed = interval == null ? null : DurationConverter.parseDuration(interval.trim());
        } catch (RuntimeException e) {
            throw new IllegalStateException(
                    property + " must be a valid duration (e.g. PT5S or 5s), but was: " + interval, e);
        }
        if (parsed == null || parsed.isZero() || parsed.isNegative()) {
            throw new IllegalStateException(property + " must be positive, but was: " + interval);
        }
    }

    public static void checkDrainMaxDuration(Duration drainMaxDuration) {
        if (drainMaxDuration == null || drainMaxDuration.isNegative()) {
            throw new IllegalStateException(
                    "quarkus.cursus.polling.drain-max-duration must not be negative, but was: " + drainMaxDuration);
        }
    }

    public static void checkPublishTimeout(Duration publishTimeout) {
        if (publishTimeout == null || publishTimeout.isZero() || publishTimeout.isNegative()) {
            throw new IllegalStateException(
                    "quarkus.cursus.publish.timeout must be positive, but was: " + publishTimeout);
        }
    }

    public static void checkHealthMaxOldestPendingAge(Duration maxOldestPendingAge) {
        if (maxOldestPendingAge != null && (maxOldestPendingAge.isZero() || maxOldestPendingAge.isNegative())) {
            throw new IllegalStateException(
                    "quarkus.cursus.health.max-oldest-pending-age must be positive, but was: " + maxOldestPendingAge);
        }
    }

    public static void checkHealthMaxDead(Long maxDead) {
        if (maxDead != null && maxDead < 0) {
            throw new IllegalStateException("quarkus.cursus.health.max-dead must not be negative, but was: " + maxDead);
        }
    }

    /**
     * For a storage with leases: the lease must outlive a cycle's publish budget, or another
     * instance could reclaim an event still being published and deliver it twice.
     *
     * @param leaseProperty the module's lease property, e.g. {@code quarkus.cursus.jdbc.lease-duration}
     */
    public static void checkLeaseLongerThanPublishTimeout(String leaseProperty, Duration leaseDuration,
                                                          Duration publishTimeout) {
        if (leaseDuration.compareTo(publishTimeout) <= 0) {
            throw new IllegalStateException(
                    leaseProperty + " (" + leaseDuration + ") must be greater than "
                            + "quarkus.cursus.publish.timeout (" + publishTimeout + ") — otherwise "
                            + "stale-lock recovery could reclaim an event's lease while another instance is "
                            + "still within its normal publish timeout for it, causing a duplicate delivery.");
        }
    }
}
