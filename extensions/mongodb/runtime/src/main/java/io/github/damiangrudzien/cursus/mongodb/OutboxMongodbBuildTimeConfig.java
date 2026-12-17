package io.github.damiangrudzien.cursus.mongodb;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;

import java.util.Optional;

/**
 * Build-time configuration of the MongoDB storage. Runtime settings are in {@link OutboxMongodbConfig}.
 */
@ConfigMapping(prefix = "quarkus.cursus.mongodb")
@ConfigRoot(phase = ConfigPhase.BUILD_AND_RUN_TIME_FIXED)
public interface OutboxMongodbBuildTimeConfig {

    /**
     * The MongoDB client holding the outbox: a named one, or unset for the default. The outbox lives
     * in that client's {@code quarkus.mongodb[."name"].database}, or in {@code outbox} without one
     * (a database in the connection string is not used). Pass {@code publish} a session of the same
     * client: a transaction belongs to one client.
     */
    Optional<String> client();
}
