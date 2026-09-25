package io.github.damiangrudzien.outbox.core.config;

import java.time.Duration;
import java.time.format.DateTimeParseException;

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
        checkRetentionDays(config.cleanup().retentionDays());
        checkDeadRetentionDays(config.cleanup().deadRetentionDays());
        checkCleanupBatchSize(config.cleanup().batchSize());
        checkPollingInterval(config.polling().interval());
        checkDrainMaxDuration(config.polling().drainMaxDuration());
        checkPublishTimeout(config.publish().timeoutSeconds());
    }

    public static void checkBatchSize(int batchSize) {
        if (batchSize <= 0) {
            throw new IllegalStateException("outbox.polling.batch-size must be positive, but was: " + batchSize);
        }
    }

    /**
     * Only a lower bound: a value above {@code outbox.polling.batch-size} can't take effect (a claim
     * never returns more than a batch) but isn't wrong — and rejecting it would make the default
     * (20) fail startup for anyone running a smaller batch size.
     */
    public static void checkMaxEventsPerAggregate(int maxEventsPerAggregate) {
        if (maxEventsPerAggregate < 1) {
            throw new IllegalStateException(
                    "outbox.ordering.max-events-per-aggregate must be at least 1, but was: " + maxEventsPerAggregate);
        }
    }

    public static void checkMaxAttempts(int maxAttempts) {
        if (maxAttempts <= 0) {
            throw new IllegalStateException("outbox.retry.max-attempts must be positive, but was: " + maxAttempts);
        }
    }

    /**
     * Zero would make every retry immediate — the retry storm exponential backoff exists to
     * prevent (a FAILED event reclaimed on every cycle, hammering a broker that is already
     * failing, and burning through max-attempts in seconds).
     */
    public static void checkRetryBaseDelay(Duration baseDelay) {
        if (baseDelay == null || baseDelay.isZero() || baseDelay.isNegative()) {
            throw new IllegalStateException("outbox.retry.base-delay must be positive, but was: " + baseDelay);
        }
    }

    public static void checkRetentionDays(int retentionDays) {
        if (retentionDays < 0) {
            throw new IllegalStateException(
                    "outbox.cleanup.retention-days must not be negative, but was: " + retentionDays);
        }
    }

    public static void checkDeadRetentionDays(int deadRetentionDays) {
        if (deadRetentionDays < 0) {
            throw new IllegalStateException(
                    "outbox.cleanup.dead-retention-days must not be negative, but was: " + deadRetentionDays);
        }
    }

    /** The cleanup job loops until a batch deletes fewer rows than this — zero would never end. */
    public static void checkCleanupBatchSize(int cleanupBatchSize) {
        if (cleanupBatchSize <= 0) {
            throw new IllegalStateException(
                    "outbox.cleanup.batch-size must be positive, but was: " + cleanupBatchSize);
        }
    }

    public static void checkPollingInterval(String pollingInterval) {
        try {
            Duration.parse(pollingInterval);
        } catch (DateTimeParseException | NullPointerException e) {
            throw new IllegalStateException(
                    "outbox.polling.interval must be a valid ISO-8601 duration (e.g. PT5S), but was: "
                            + pollingInterval, e);
        }
    }

    public static void checkDrainMaxDuration(Duration drainMaxDuration) {
        if (drainMaxDuration == null || drainMaxDuration.isNegative()) {
            throw new IllegalStateException(
                    "outbox.polling.drain-max-duration must not be negative, but was: " + drainMaxDuration);
        }
    }

    public static void checkPublishTimeout(long publishTimeoutSeconds) {
        if (publishTimeoutSeconds <= 0) {
            throw new IllegalStateException(
                    "outbox.publish.timeout-seconds must be positive, but was: " + publishTimeoutSeconds);
        }
    }
}
