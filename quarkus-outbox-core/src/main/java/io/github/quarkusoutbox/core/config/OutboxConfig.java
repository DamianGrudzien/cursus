package io.github.quarkusoutbox.core.config;

import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import io.smallrye.config.WithName;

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
     * Cleanup configuration.
     */
    Cleanup cleanup();

    /**
     * Kafka-specific configuration.
     */
    Kafka kafka();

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
         */
        @WithDefault("")
        @WithName("topic-prefix")
        String topicPrefix();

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
    }
}
