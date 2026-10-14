package io.github.damiangrudzien.outbox.mongodb.internal;

import java.time.Duration;

/**
 * MongoDB-specific config rules, checked at build time by {@code QuarkusMongodbBuildSteps} and
 * again at startup by {@link MongoOutboxRecorder#validateConfig} against the real runtime values —
 * same code both times, like {@code JdbcConfigRules}.
 */
public final class MongoConfigRules {

    private MongoConfigRules() {
    }

    /**
     * The lease must outlive a cycle's publish phase (bounded by
     * {@code quarkus.outbox.publish.timeout}), otherwise another instance could reclaim and
     * re-publish an event while the instance that claimed it is still within its normal publish
     * timeout — a duplicate delivery, not just a delay.
     */
    public static void checkLeaseLongerThanPublishTimeout(Duration leaseDuration, Duration publishTimeout) {
        if (leaseDuration.compareTo(publishTimeout) <= 0) {
            throw new IllegalStateException(
                    "quarkus.outbox.mongodb.lease-duration (" + leaseDuration + ") must be greater than "
                            + "quarkus.outbox.publish.timeout (" + publishTimeout + ") — otherwise "
                            + "stale-lock recovery could reclaim an event's lease while another instance is "
                            + "still within its normal publish timeout for it, causing a duplicate delivery.");
        }
    }
}
