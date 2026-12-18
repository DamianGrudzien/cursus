package io.github.damiangrudzien.cursus.jdbc;

import io.github.damiangrudzien.cursus.core.internal.config.OutboxConfigRules;
import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

import java.time.Duration;

/**
 * Runtime configuration of the JDBC storage.
 */
@ConfigMapping(prefix = "quarkus.cursus.jdbc")
@ConfigRoot(phase = ConfigPhase.RUN_TIME)
public interface OutboxJdbcConfig {

    /**
     * Whether the outbox table and its indexes are created at startup. Disable it when managing the
     * schema with the Flyway or Liquibase scripts under {@code db/} in this jar.
     */
    @WithDefault("true")
    boolean autoCreateTable();

    /**
     * How long a claim holds its events. An event whose lease has expired, e.g. because its instance
     * crashed, goes back to {@code PENDING}. Must be longer than {@code quarkus.cursus.publish.timeout}.
     */
    @WithDefault(OutboxConfigRules.DEFAULT_LEASE_DURATION)
    Duration leaseDuration();
}
