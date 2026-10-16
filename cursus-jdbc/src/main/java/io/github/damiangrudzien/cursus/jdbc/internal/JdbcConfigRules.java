package io.github.damiangrudzien.cursus.jdbc.internal;

import java.time.Duration;

/**
 * JDBC-specific config rules, checked at build time by {@code QuarkusJdbcBuildSteps} and again at
 * startup by {@link JdbcOutboxRecorder#validateConfig} against the real runtime values — same code both times, see {@code OutboxConfigRules} for the storage-agnostic ones.
 */
public final class JdbcConfigRules {

    private JdbcConfigRules() {
    }

    /**
     * A claimed row stays PROCESSING for as long as its cycle's publish phase legitimately runs,
     * which is bounded by {@code quarkus.cursus.publish.timeout} (OutboxProcessor's batch
     * deadline). The lease must outlive that, otherwise stale-lock recovery on another instance
     * could reclaim (and re-publish) an event while the instance that claimed it is still within
     * its normal publish timeout — a duplicate delivery, not just a delay.
     */
    public static void checkLeaseLongerThanPublishTimeout(Duration leaseDuration, Duration publishTimeout) {
        if (leaseDuration.compareTo(publishTimeout) <= 0) {
            throw new IllegalStateException(
                    "quarkus.cursus.jdbc.lease-duration (" + leaseDuration + ") must be greater than "
                            + "quarkus.cursus.publish.timeout (" + publishTimeout + ") — otherwise "
                            + "stale-lock recovery could reclaim an event's lease while another instance is "
                            + "still within its normal publish timeout for it, causing a duplicate delivery.");
        }
    }
}
