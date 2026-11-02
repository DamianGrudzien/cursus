package io.github.damiangrudzien.cursus.jdbc;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;

import java.util.Optional;

/**
 * Build-time configuration of the JDBC storage. Runtime settings are in {@link OutboxJdbcConfig}.
 */
@ConfigMapping(prefix = "quarkus.cursus.jdbc")
@ConfigRoot(phase = ConfigPhase.BUILD_AND_RUN_TIME_FIXED)
public interface OutboxJdbcBuildTimeConfig {

    /**
     * The datasource holding the outbox table: a named one, or unset for the default. It must be
     * the one your business writes use: {@code publish()} joins their transaction, which can't span
     * two non-XA datasources. The build fails if it isn't configured.
     */
    Optional<String> datasource();
}
