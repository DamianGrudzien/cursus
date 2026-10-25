package io.github.damiangrudzien.cursus.mongodb;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;

import java.util.Optional;

/**
 * Build-time configuration of the MongoDB storage module ({@code quarkus.cursus.mongodb.*}),
 * fixed when the application is built. Runtime settings are in {@link OutboxMongodbConfig}.
 */
@ConfigMapping(prefix = "quarkus.cursus.mongodb")
@ConfigRoot(phase = ConfigPhase.BUILD_AND_RUN_TIME_FIXED)
public interface OutboxMongodbBuildTimeConfig {

    /**
     * The MongoDB client holding the outbox collection: the name of a named client
     * ({@code quarkus.mongodb."name".*}), or unset for the default one. The outbox lives in that
     * client's database ({@code quarkus.mongodb."name".database}; {@code outbox} if unset). Pass
     * {@code MongoOutboxService.publish} a session of the same client: a transaction belongs to
     * one client.
     */
    Optional<String> client();
}
