package io.github.damiangrudzien.cursus.jdbc;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import io.smallrye.config.WithName;

import java.time.Duration;

/**
 * Configuration of the JDBC storage module ({@code quarkus.cursus.jdbc.*}), consumed by
 * {@link JdbcOutboxRepository} and {@code JdbcOutboxRecorder}.
 */
@ConfigMapping(prefix = "quarkus.cursus.jdbc")
@ConfigRoot(phase = ConfigPhase.RUN_TIME)
public interface OutboxJdbcConfig {

    /**
     * Whether {@code JdbcOutboxRepository} auto-creates the outbox table (and its indexes) at
     * startup. Disable when managing the schema via the Flyway/Liquibase migrations shipped under
     * {@code db/flyway} and {@code db/liquibase} in this module's jar.
     * Default: {@code true}
     */
    @WithDefault("true")
    @WithName("auto-create-table")
    boolean autoCreateTable();

    /**
     * How long a claimed event's {@code locked_until} lease is held before it becomes eligible
     * for stale-lock recovery. Set on every successful claim as {@code now + leaseDuration}; a
     * {@code PROCESSING} row whose lease has expired (e.g. the claiming instance crashed
     * mid-publish) is reset back to {@code PENDING} by
     * {@code JdbcOutboxRepository.recoverStaleLocks()}, which {@code OutboxProcessor} calls at the
     * start of every polling cycle. Must be longer than {@code quarkus.cursus.publish.timeout}.
     * Default: {@code PT30S}
     */
    @WithDefault("PT30S")
    @WithName("lease-duration")
    Duration leaseDuration();
}
