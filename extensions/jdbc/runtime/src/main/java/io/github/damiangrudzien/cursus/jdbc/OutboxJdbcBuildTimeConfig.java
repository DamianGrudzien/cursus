package io.github.damiangrudzien.cursus.jdbc;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;

import java.util.Optional;

/**
 * Build-time configuration of the JDBC storage module ({@code quarkus.cursus.jdbc.*}), fixed when
 * the application is built. Runtime settings are in {@link OutboxJdbcConfig}.
 */
@ConfigMapping(prefix = "quarkus.cursus.jdbc")
@ConfigRoot(phase = ConfigPhase.BUILD_AND_RUN_TIME_FIXED)
public interface OutboxJdbcBuildTimeConfig {

    /**
     * The datasource holding the outbox table: the name of a named datasource
     * ({@code quarkus.datasource."name".*}), or unset for the default one. It must be the
     * datasource your business writes use — {@code OutboxService.publish()} joins their
     * transaction, and one transaction can't span two non-XA datasources. The build fails if no
     * datasource of that name is configured.
     */
    Optional<String> datasource();
}
