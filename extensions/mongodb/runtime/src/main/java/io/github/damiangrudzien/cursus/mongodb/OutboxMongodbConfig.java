package io.github.damiangrudzien.cursus.mongodb;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import io.smallrye.config.WithName;

import java.time.Duration;

/**
 * Configuration of the MongoDB storage module ({@code quarkus.cursus.mongodb.*}), consumed by
 * {@link MongoOutboxRepository} and {@code MongoOutboxRecorder}. The database itself is
 * {@code quarkus.mongodb.database}.
 */
@ConfigMapping(prefix = "quarkus.cursus.mongodb")
@ConfigRoot(phase = ConfigPhase.RUN_TIME)
public interface OutboxMongodbConfig {

    /**
     * Whether {@code MongoOutboxRepository} auto-creates the outbox collection, its
     * {@code <collection-name>_counters} collection and the indexes at startup. With
     * {@code false}, create both collections yourself before the first publish: a collection
     * created implicitly inside concurrent publishing transactions makes them conflict.
     * Default: {@code true}
     */
    @WithDefault("true")
    @WithName("auto-create-collection")
    boolean autoCreateCollection();

    /**
     * Name of the MongoDB collection outbox events are stored in; the per-aggregate sequence
     * counters live in {@code <collection-name>_counters}.
     * Default: {@code outbox_events}
     */
    @WithDefault("outbox_events")
    @WithName("collection-name")
    String collectionName();

    /**
     * How long a claimed event's {@code lockedUntil} lease is held before it becomes eligible for
     * stale-lock recovery — same semantics as {@code quarkus.cursus.jdbc.lease-duration}. Must be
     * longer than {@code quarkus.cursus.publish.timeout}.
     * Default: {@code PT30S}
     */
    @WithDefault("PT30S")
    @WithName("lease-duration")
    Duration leaseDuration();
}
