package io.github.damiangrudzien.outbox.jdbc;

/**
 * JDBC-specific config rules, checked at build time by {@code QuarkusJdbcBuildSteps} and again at
 * startup by {@link JdbcOutboxRecorder#validateConfig} against the real runtime values — same code both times, see {@code OutboxConfigRules} for the storage-agnostic ones.
 */
public final class JdbcConfigRules {

    private JdbcConfigRules() {
    }

    /**
     * A claimed row stays PROCESSING for as long as its cycle's publish phase legitimately runs,
     * which is bounded by {@code outbox.publish.timeout-seconds} (OutboxProcessor's batch
     * deadline). The lease must outlive that, otherwise stale-lock recovery on another instance
     * could reclaim (and re-publish) an event while the instance that claimed it is still within
     * its normal publish timeout — a duplicate delivery, not just a delay.
     */
    public static void checkLeaseLongerThanPublishTimeout(long leaseDurationSeconds, long publishTimeoutSeconds) {
        if (leaseDurationSeconds <= publishTimeoutSeconds) {
            throw new IllegalStateException(
                    "outbox.jdbc.lease-duration-seconds (" + leaseDurationSeconds + "s) must be greater than "
                            + "outbox.publish.timeout-seconds (" + publishTimeoutSeconds + "s) — otherwise "
                            + "stale-lock recovery could reclaim an event's lease while another instance is "
                            + "still within its normal publish timeout for it, causing a duplicate delivery.");
        }
    }
}
