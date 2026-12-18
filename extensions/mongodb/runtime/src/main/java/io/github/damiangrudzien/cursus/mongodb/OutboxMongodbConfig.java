package io.github.damiangrudzien.cursus.mongodb;

import io.github.damiangrudzien.cursus.core.internal.config.OutboxConfigRules;
import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

import java.time.Duration;

/**
 * Runtime configuration of the MongoDB storage.
 */
@ConfigMapping(prefix = "quarkus.cursus.mongodb")
@ConfigRoot(phase = ConfigPhase.RUN_TIME)
public interface OutboxMongodbConfig {

    /**
     * Whether the collections and indexes are created at startup. If not, create both collections
     * and the indexes listed in the README before the first publish: created implicitly, the
     * collections make concurrent transactions conflict, and without the indexes every claim scans
     * the collection.
     */
    @WithDefault("true")
    boolean autoCreateCollection();

    /**
     * Name of the outbox collection. The sequence counters live in {@code <name>_counters}.
     */
    @WithDefault("outbox_events")
    String collectionName();

    /**
     * How long a claim holds its events. An event whose lease has expired, e.g. because its instance
     * crashed, goes back to {@code PENDING}. Must be longer than {@code quarkus.cursus.publish.timeout}.
     */
    @WithDefault(OutboxConfigRules.DEFAULT_LEASE_DURATION)
    Duration leaseDuration();
}
