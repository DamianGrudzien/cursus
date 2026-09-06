package io.github.quarkusoutbox.core.config;

import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import io.smallrye.config.WithName;

import java.time.Duration;
import java.util.Optional;

/**
 * Configuration for the Quarkus Outbox library.
 * <p>
 * All properties are prefixed with {@code outbox}.
 *
 * <pre>
 * # application.properties example
 * outbox.enabled=true
 * outbox.polling.interval=PT5S
 * outbox.polling.batch-size=100
 * outbox.retry.max-attempts=5
 * outbox.cleanup.enabled=true
 * outbox.cleanup.retention-days=7
 * outbox.kafka.topic-prefix=
 * outbox.kafka.default-topic=outbox-events
 * </pre>
 */
@ConfigMapping(prefix = "outbox")
public interface OutboxConfig {

    /**
     * Whether the outbox processor is enabled.
     * Default: {@code true}
     */
    @WithDefault("true")
    boolean enabled();

    /**
     * Polling configuration.
     */
    Polling polling();

    /**
     * Retry configuration.
     */
    Retry retry();

    /**
     * Publish timeout configuration.
     */
    Publish publish();

    /**
     * Cleanup configuration.
     */
    Cleanup cleanup();

    /**
     * Kafka-specific configuration.
     */
    Kafka kafka();

    /**
     * JDBC-specific configuration.
     */
    Jdbc jdbc();

    /**
    * Repository specific configuration
    */
    Repository repository();

    interface Polling {
        /**
         * How often the scheduler polls for pending events (ISO-8601 duration).
         * Default: {@code PT5S} (every 5 seconds)
         */
        @WithDefault("PT5S")
        String interval();

        /**
         * Maximum number of events to process per polling cycle.
         * Default: {@code 100}
         */
        @WithDefault("100")
        int batchSize();
    }

    interface Retry {
        /**
         * Maximum number of publish attempts before marking event as DEAD.
         * Default: {@code 5}
         */
        @WithDefault("5")
        int maxAttempts();

        /**
         * Whether to include FAILED events in each polling cycle for retry.
         * Default: {@code true}
         */
        @WithDefault("true")
        boolean enabled();

        /**
         * Delay time for first failed attempt.
         * Default: {@code PT1M} (standard 1 minutes delay)
         */
        @WithDefault("PT1M")
        Duration baseDelay();
    }

    interface Publish {
        /**
         * How long to wait for a single event to be acknowledged by the publisher (e.g. a
         * Kafka broker ack) before treating the attempt as a timeout/failure. Shared by
         * {@code OutboxProcessor} (bounding {@code publishAsync()}'s future) and the built-in
         * Kafka publisher's synchronous {@code publish()} method, so it only needs to be
         * tuned in one place.
         * Default: {@code 10}
         */
        @WithDefault("10")
        @WithName("timeout-seconds")
        long timeoutSeconds();
    }

    interface Cleanup {
        /**
         * Whether to automatically delete old PUBLISHED events.
         * Default: {@code true}
         */
        @WithDefault("true")
        boolean enabled();

        /**
         * How many days to keep PUBLISHED events before deletion.
         * Default: {@code 7}
         */
        @WithDefault("7")
        @WithName("retention-days")
        int retentionDays();

        /**
         * Whether the same cleanup job also deletes old DEAD events.
         * <p>
         * Disabled by default: a DEAD event is one that was never delivered, so deleting it
         * discards data. Enable this only once you have a dead-letter process (see
         * {@code OutboxDeadEvent}) that captures those events elsewhere.
         * Default: {@code false}
         */
        @WithDefault("false")
        @WithName("dead-enabled")
        boolean deadEnabled();

        /**
         * How many days to keep DEAD events (counted from {@code createdAt}, since a DEAD
         * event has no {@code publishedAt}) before deletion. Only applies when
         * {@link #deadEnabled()} is {@code true}.
         * Default: {@code 30}
         */
        @WithDefault("30")
        @WithName("dead-retention-days")
        int deadRetentionDays();

        /**
         * Cron expression or interval for the cleanup job.
         * Default: runs every day at midnight.
         */
        @WithDefault("0 0 0 * * ?")
        String cron();
    }

    interface Kafka {
        /**
         * Optional prefix applied to all Kafka topic names.
         * E.g. with prefix {@code myapp.} and eventType {@code OrderCreated}
         * the topic becomes {@code myapp.OrderCreated}.
         * <p>
         * Unset (not an empty-string default): SmallRye Config's built-in {@code String}
         * converter treats an empty value as absent, so a required {@code String} property
         * with {@code @WithDefault("")} fails eager {@code @ConfigMapping} validation.
         */
        @WithName("topic-prefix")
        Optional<String> topicPrefix();

        /**
         * Default topic used when topic routing cannot be determined.
         * Default: {@code outbox-events}
         */
        @WithDefault("outbox-events")
        @WithName("default-topic")
        String defaultTopic();

        /**
         * Whether to use {@code aggregateType.eventType} as the topic name.
         * E.g. {@code Order.OrderCreated}. Takes precedence over topicPrefix.
         * Default: {@code false}
         */
        @WithDefault("false")
        @WithName("use-aggregate-type-as-topic-prefix")
        boolean useAggregateTypeAsTopicPrefix();

        /**
         * Whether the {@code _outbox_topic} event header is honored to override the
         * destination topic. Disable this if {@code OutboxEvent.headers} may ever be
         * populated (directly or indirectly) from data an attacker can influence — otherwise
         * they could redirect the message to an arbitrary Kafka topic.
         * Default: {@code true}
         */
        @WithDefault("true")
        @WithName("allow-topic-override-header")
        boolean allowTopicOverrideHeader();

        /**
         * Kafka producer client configuration.
         */
        Producer producer();

        interface Producer {
            /**
             * Default: {@code localhost:9092}
             */
            @WithDefault("localhost:9092")
            @WithName("bootstrap-servers")
            String bootstrapServers();

            /**
             * Default: {@code all}
             */
            @WithDefault("all")
            String acks();

            /**
             * Default: {@code 3}
             */
            @WithDefault("3")
            int retries();

            /**
             * Default: {@code 5}
             */
            @WithDefault("5")
            @WithName("linger-ms")
            int lingerMs();

            /**
             * Default: {@code true}
             */
            @WithDefault("true")
            @WithName("enable-idempotence")
            boolean enableIdempotence();

            /**
             * Optional Kafka producer {@code client.id}. Unset by default.
             */
            @WithName("client-id")
            Optional<String> clientId();

            /**
             * How long shutdown waits for in-flight/buffered records to be acknowledged
             * before the producer is force-closed and the remaining records are dropped.
             * Default: {@code 30}
             */
            @WithDefault("30")
            @WithName("close-timeout-seconds")
            long closeTimeoutSeconds();
        }
    }

    interface Jdbc {
        /**
         * Whether to auto-create the outbox table on startup.
         * Disable when managing the schema via Flyway/Liquibase.
         * Default: {@code true}
         */
        @WithDefault("true")
        @WithName("auto-create-table")
        boolean autoCreateTable();

        /**
         * How long (seconds) a claimed event's lease is held before it is eligible for
         * stale-lock recovery.
         * Default: {@code 30}
         */
        @WithDefault("30")
        @WithName("lease-duration-seconds")
        int leaseDurationSeconds();
    }

    /**
     * Selects which built-in {@code OutboxRepository} implementation is activated when more
     * than one storage module is on the classpath.
     * <p>
     * This is a <b>build-time</b> property: the storage modules gate their beans with
     * {@code @IfBuildProperty(name = "outbox.repository.type", ...)}, so changing it requires
     * a rebuild (or a Quarkus dev-mode restart), not just a restart of the packaged app.
     * The value is also exposed here so it is a known config key and shows up in config docs.
     * Only one built-in module can have flag enableIfMissing = true. Currently set to default for jdbc.
     */
    interface Repository {

        /**
         * Storage backend to use: {@code jdbc} or {@code mongodb}.
         * Default: {@code jdbc}
         */
        @WithDefault("jdbc")
        String type();
    }
}
