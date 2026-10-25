package io.github.damiangrudzien.cursus.core.internal.config;

import io.github.damiangrudzien.cursus.core.config.OutboxConfig;
import io.quarkus.runtime.configuration.DurationConverter;

import java.time.Duration;

/**
 * The storage-agnostic {@link OutboxConfig} rules, checked twice with the same code:
 * <ul>
 *   <li>at build time by {@code QuarkusCoreBuildSteps.validateOutboxConfig()}, against whatever
 *       config sources are visible then — a fast failure for mistakes in
 *       {@code application.properties};</li>
 *   <li>at startup ({@code RUNTIME_INIT}, before the scheduler's first tick) by
 *       {@code OutboxConfigRecorder}, against the real runtime values — environment variables or
 *       a config source added at deployment bypass the build-time check entirely.</li>
 * </ul>
 * Each check throws {@link IllegalStateException} naming the property and the offending value.
 * Takes plain values, not {@code OutboxConfig}, because at build time {@code OutboxConfig} (a
 * runtime mapping) isn't available.
 */
public final class OutboxConfigRules {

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
        checkDrainMaxDuration(config.polling().drainMaxDuration());
        checkPublishTimeout(config.publish().timeout());
        checkHealthMaxOldestPendingAge(config.health().maxOldestPendingAge().orElse(null));
        checkHealthMaxDead(config.health().maxDead().orElse(null));
    }

    public static void checkBatchSize(int batchSize) {
        if (batchSize <= 0) {
            throw new IllegalStateException("quarkus.cursus.polling.batch-size must be positive, but was: " + batchSize);
        }
    }

    /**
     * Only a lower bound: a value above {@code quarkus.cursus.polling.batch-size} can't take effect
     * (a claim never returns more than a batch) but isn't wrong — and rejecting it would make the
     * default (20) fail startup for anyone running a smaller batch size.
     */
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

    /**
     * Zero would make every retry immediate — the retry storm exponential backoff exists to
     * prevent (a FAILED event reclaimed on every cycle, hammering a broker that is already
     * failing, and burning through max-attempts in seconds).
     */
    public static void checkRetryBaseDelay(Duration baseDelay) {
        if (baseDelay == null || baseDelay.isZero() || baseDelay.isNegative()) {
            throw new IllegalStateException("quarkus.cursus.retry.base-delay must be positive, but was: " + baseDelay);
        }
    }

    /** Below {@code base-delay} the cap would replace even the first delay, which is never meant. */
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

    /** The cleanup job loops until a batch deletes fewer rows than this — zero would never end. */
    public static void checkCleanupBatchSize(int cleanupBatchSize) {
        if (cleanupBatchSize <= 0) {
            throw new IllegalStateException(
                    "quarkus.cursus.cleanup.batch-size must be positive, but was: " + cleanupBatchSize);
        }
    }

    /**
     * A {@code String}, not a {@code Duration}, because {@code @Scheduled(every = ...)} reads it —
     * parsed with the same converter Quarkus uses for {@code Duration} config values, so both
     * {@code PT5S} and {@code 5s} are accepted, like everywhere else.
     */
    public static void checkPollingInterval(String pollingInterval) {
        try {
            if (pollingInterval == null || DurationConverter.parseDuration(pollingInterval.trim()) == null) {
                throw new IllegalArgumentException("empty value");
            }
        } catch (RuntimeException e) {
            throw new IllegalStateException(
                    "quarkus.cursus.polling.interval must be a valid duration (e.g. PT5S or 5s), but was: "
                            + pollingInterval, e);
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

    /** Unset is fine; set, it must be positive. */
    public static void checkHealthMaxOldestPendingAge(Duration maxOldestPendingAge) {
        if (maxOldestPendingAge != null && (maxOldestPendingAge.isZero() || maxOldestPendingAge.isNegative())) {
            throw new IllegalStateException(
                    "quarkus.cursus.health.max-oldest-pending-age must be positive, but was: " + maxOldestPendingAge);
        }
    }

    /** Unset is fine; set, it must not be negative. */
    public static void checkHealthMaxDead(Long maxDead) {
        if (maxDead != null && maxDead < 0) {
            throw new IllegalStateException("quarkus.cursus.health.max-dead must not be negative, but was: " + maxDead);
        }
    }

    /**
     * For a storage module with leases (JDBC, MongoDB): a claimed event stays PROCESSING for as
     * long as its cycle's publish phase legitimately runs, which is bounded by
     * {@code quarkus.cursus.publish.timeout} (the processor's batch deadline). The lease must
     * outlive that, otherwise stale-lock recovery on another instance could reclaim (and
     * re-publish) an event while the instance that claimed it is still within its normal publish
     * timeout — a duplicate delivery, not just a delay.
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
