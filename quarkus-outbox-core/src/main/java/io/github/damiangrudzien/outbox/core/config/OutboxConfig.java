package io.github.damiangrudzien.outbox.core.config;

import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;
import io.smallrye.config.WithName;

import java.time.Duration;
import java.util.Map;
import java.util.Optional;

/**
 * Configuration for the Quarkus Outbox library, consumed by
 * {@code OutboxProcessor}, {@code JdbcOutboxRepository} and
 * {@code KafkaOutboxEventPublisher}.
 * <p>
 * All properties are prefixed with {@code outbox}. See the README's configuration reference
 * for the full table of properties and their behavioral effects.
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
     * Master switch for the whole library. When {@code false}, {@code OutboxProcessor}'s
     * {@code @Scheduled} polling and cleanup jobs both no-op on every invocation — the jobs
     * stay registered with Quarkus Scheduler, they just skip their work. Does not affect
     * {@code OutboxService.publish()}, which still persists events regardless.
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
     * Per-aggregate delivery ordering configuration.
     */
    Ordering ordering();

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
     * MongoDB-specific configuration.
     */
    Mongodb mongodb();

    /**
     * Repository selection configuration.
     */
    Repository repository();

    /**
     * Metrics configuration.
     */
    Metrics metrics();

    interface Polling {
        /**
         * How often {@code OutboxProcessor}'s polling job runs (ISO-8601 duration), i.e. how
         * often it claims a new batch of {@code PENDING}/{@code FAILED} events and attempts to
         * publish them.
         * Default: {@code PT5S} (every 5 seconds)
         */
        @WithDefault("PT5S")
        String interval();

        /**
         * Maximum number of events claimed per polling cycle, shared between newly-claimed
         * {@code PENDING} events and, if {@link Retry#enabled()}, {@code FAILED} events eligible
         * for a retry. Note that per-aggregate ordering guarantees mean a single batch never
         * contains two events for the same {@code aggregateId}, so throughput per aggregate is
         * capped at one event per claim regardless of this value — see {@link #drainMaxDuration()}
         * for how consecutive claims within one scheduled run lift that cap above one event per
         * {@link #interval()}.
         * Default: {@code 100}
         */
        @WithDefault("100")
        int batchSize();

        /**
         * Upper bound on how long one scheduled run keeps claiming follow-up batches back to back
         * ("draining") instead of waiting for the next {@link #interval()} tick.
         * <p>
         * After a claim-publish-persist cycle, {@code OutboxProcessor} immediately starts another
         * one as long as the previous cycle made progress — it claimed and published at least one
         * event, persisted the outcomes without falling back to per-event transactions, and its
         * sends didn't run into {@link Publish#timeoutSeconds()} — this budget hasn't elapsed,
         * and the application isn't shutting down. The loop continues on <em>any</em> non-empty
         * claim, not only on a full batch: a handful of hot aggregates never fill a batch (each
         * contributes at most one event per claim), yet are exactly the backlog draining exists
         * for. Partial publish failures don't stop it — a failed event blocks only its own
         * aggregate until its retry backoff elapses — but a cycle that published nothing does,
         * which keeps a broker outage from churning every aggregate's head event through FAILED
         * in one run.
         * <p>
         * This lifts the per-aggregate throughput ceiling from one event per {@link #interval()}
         * to roughly one event per cycle round-trip (claim + broker ack + persist), without
         * changing the ordering guarantee: each cycle still claims at most one event per
         * aggregate, and only after the previous one's outcome is committed. {@code PT0S}
         * disables draining (exactly one cycle per scheduled run, the pre-drain behavior). An
         * idle outbox is unaffected either way — an empty claim always ends the run.
         * Default: {@code PT5S}
         */
        @WithDefault("PT5S")
        Duration drainMaxDuration();
    }

    interface Retry {
        /**
         * Number of failed publish attempts (i.e. {@link
         * io.github.damiangrudzien.outbox.core.model.OutboxEvent#getRetryCount()}) at which
         * {@code OutboxProcessor} transitions an event to {@code DEAD} instead of scheduling
         * another retry.
         * Default: {@code 5}
         */
        @WithDefault("5")
        int maxAttempts();

        /**
         * Whether {@code OutboxProcessor} also claims {@code FAILED} events (whose backoff delay
         * has elapsed) to fill the remainder of each batch, alongside newly-claimed
         * {@code PENDING} events.
         * <p>
         * When {@code false}, a failed publish attempt goes straight to {@code DEAD} instead of
         * {@code FAILED} — {@code OutboxProcessor} never claims {@code FAILED} events for another
         * attempt with this setting off, so leaving the event in {@code FAILED} would mean it's
         * silently stuck forever: no automatic retry, no {@code DEAD} monitoring (log/metric/CDI
         * event), and (unless {@link Ordering#deadBlocksAggregate()} is set to {@code false}) its
         * aggregate blocked indefinitely with no visible signal of why. Going straight to
         * {@code DEAD} instead surfaces the failure through the normal DEAD-monitoring channels
         * right away.
         * Default: {@code true}
         */
        @WithDefault("true")
        boolean enabled();

        /**
         * Base backoff delay used to compute {@link
         * io.github.damiangrudzien.outbox.core.model.OutboxEvent#getNextRetryAt()} after a failed publish
         * attempt: {@code now + baseDelay * 2^retryCount} (exponential backoff), computed by
         * {@code OutboxEvent.markFailed}.
         * Default: {@code PT1M} (1 minute)
         */
        @WithDefault("PT1M")
        Duration baseDelay();
    }

    interface Ordering {
        /**
         * Whether a {@code DEAD} event keeps blocking further delivery for its
         * {@code aggregateId}, the same way a {@code PROCESSING} or {@code FAILED} event already
         * does (see the {@code NOT EXISTS} predicate in {@code JdbcOutboxRepository}'s claim
         * queries).
         * <p>
         * {@code true} (the default) preserves this library's per-aggregate ordering guarantee
         * all the way through a permanent failure: once an event of a given aggregate goes
         * {@code DEAD}, every later PENDING event of that same aggregate stays unclaimed until an
         * operator resolves it (e.g. via a requeue — see {@code JdbcOutboxRepository.requeueDeadEvent}).
         * This also means a requeued event can never be reordered behind newer same-aggregate
         * events that already published, since those were blocked the whole time it was DEAD.
         * <p>
         * Setting this to {@code false} restores the pre-1.0 behavior: a {@code DEAD} event no
         * longer blocks its aggregate, so later events of the same aggregate keep flowing —
         * trading the ordering guarantee for throughput when a single permanently-failed event
         * shouldn't be allowed to stall everything else for that aggregate. Do not requeue a DEAD
         * event by hand with this set to {@code false} without checking whether newer events of
         * the same aggregate already published — a manual requeue at that point delivers the
         * requeued event out of order.
         * Default: {@code true}
         */
        @WithDefault("true")
        @WithName("dead-blocks-aggregate")
        boolean deadBlocksAggregate();

        /**
         * Maximum number of consecutive {@code PENDING} events of one {@code aggregateId} that a
         * single claim may take (a "chain"), instead of only the earliest one.
         * <p>
         * {@code OutboxProcessor} publishes a chain strictly sequentially — event {@code n+1} is
         * handed to the publisher only after the broker acknowledged event {@code n} — while
         * different aggregates' chains still publish concurrently. If an event in a chain fails
         * or times out, it goes {@code FAILED}/{@code DEAD} as usual and every later event of the
         * chain, never handed to the publisher, is released back to {@code PENDING} untouched
         * (no retry counted). Per-aggregate ordering of first deliveries is therefore preserved;
         * as before, redeliveries after a lost ack or lease expiry can arrive after later events,
         * so consumers must stay idempotent.
         * <p>
         * Chains only start from {@code PENDING} events: a retry of a {@code FAILED} event is
         * always a chain of one. {@code 1} restores the one-event-per-aggregate-per-claim
         * behavior. Must be at least {@code 1}; values above {@link Polling#batchSize()} are
         * allowed and simply can't take effect (a claim never returns more than a batch). A chain
         * is bounded by {@link Publish#timeoutSeconds()} as a whole — events not yet handed off
         * when that budget runs out are released, not failed — so {@code K * broker round-trip}
         * should stay comfortably below it.
         * <p>
         * Default {@code 20}: every stress scenario (hot aggregates, failures and lost acks
         * mid-chain, instance crashes, a 1M-event soak) ran with chains of up to 50 without an
         * ordering violation, while chains of one leave a hot aggregate capped at one event per
         * cycle.
         * Default: {@code 20}
         */
        @WithDefault("20")
        int maxEventsPerAggregate();
    }

    interface Publish {
        /**
         * How long {@code OutboxProcessor} is willing to wait, in total, for every event in one
         * polling-cycle batch to be acknowledged by the publisher (e.g. Kafka broker acks) before
         * treating whichever attempts are still outstanding as timed out. This is a single
         * deadline shared by the whole batch, computed once when the batch starts waiting, not a
         * per-event timeout restarted for each one — every event is already published
         * concurrently, so a shared deadline bounds total wall-clock wait at this value
         * regardless of {@code outbox.polling.batch-size}, instead of letting per-event timeouts
         * stack up to {@code batch-size * timeoutSeconds} in the worst case. Also used as-is by
         * the built-in Kafka publisher's synchronous {@code publish()} method (a single-event
         * call, so there the whole value applies to that one event) and by
         * {@code KafkaProducerFactory} to bound the producer's {@code max.block.ms}, so it only
         * needs to be tuned in one place.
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
         * Maximum number of rows deleted per {@code DELETE} statement by the cleanup job.
         * {@code OutboxProcessor} calls {@code OutboxRepository.deletePublishedOlderThan}/
         * {@code deleteDeadOlderThan} repeatedly, once per batch, until a call deletes fewer than
         * this many rows — each batch is its own short transaction, so a large backlog is cleaned
         * up incrementally instead of one unbounded {@code DELETE} holding locks and generating
         * replication/WAL volume for the entire backlog at once.
         * Default: {@code 1000}
         */
        @WithDefault("1000")
        @WithName("batch-size")
        int batchSize();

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
         * Only used as the third step of {@code KafkaOutboxEventPublisher.resolveTopic}'s
         * resolution order — after the {@code _outbox_topic} header override and
         * {@link #useAggregateTypeAsTopicPrefix()} — and only when {@code eventType} is present.
         * <p>
         * Unset (not an empty-string default): SmallRye Config's built-in {@code String}
         * converter treats an empty value as absent, so a required {@code String} property
         * with {@code @WithDefault("")} fails eager {@code @ConfigMapping} validation.
         */
        @WithName("topic-prefix")
        Optional<String> topicPrefix();

        /**
         * Fallback topic used by {@code KafkaOutboxEventPublisher.resolveTopic} when none of the
         * higher-priority resolution steps (header override, {@link
         * #useAggregateTypeAsTopicPrefix()}, {@link #topicPrefix()} + {@code eventType}) apply —
         * in practice, only when {@code eventType} is blank.
         * Default: {@code outbox-events}
         */
        @WithDefault("outbox-events")
        @WithName("default-topic")
        String defaultTopic();

        /**
         * Whether to route to {@code aggregateType.eventType} as the topic name (e.g.
         * {@code Order.OrderCreated}) when {@code aggregateType} is present. Checked by
         * {@code KafkaOutboxEventPublisher.resolveTopic} before {@link #topicPrefix()}, so it
         * takes precedence over it when both would otherwise apply.
         * Default: {@code false}
         */
        @WithDefault("false")
        @WithName("use-aggregate-type-as-topic-prefix")
        boolean useAggregateTypeAsTopicPrefix();

        /**
         * Whether the {@code _outbox_topic} event header is honored to override the
         * destination topic.
         * <p>
         * Defaults to {@code false}: {@code OutboxEvent.headers} usually ends up populated
         * (directly or indirectly) from data the application only partially controls, and a
         * header-driven topic override is a way for that data to redirect a message to an
         * arbitrary Kafka topic — the safe default is to require an explicit opt-in. Whatever
         * topic a header override resolves to is still validated against Kafka's legal topic-name
         * charset before every send (see {@code KafkaOutboxEventPublisher.resolveTopic}), but that
         * charset check alone doesn't stop a legal-looking topic name from being the wrong one.
         * Default: {@code false}
         */
        @WithDefault("false")
        @WithName("allow-topic-override-header")
        boolean allowTopicOverrideHeader();

        /**
         * Kafka producer client configuration.
         */
        Producer producer();

        interface Producer {
            /**
             * Defaults to Quarkus's standard {@code kafka.bootstrap.servers}, so the broker Kafka
             * Dev Services starts in dev and test mode (which publishes its address under that
             * key) is picked up without extra configuration; {@code localhost:9092} if that isn't
             * set either.
             * Default: {@code ${kafka.bootstrap.servers:localhost:9092}}
             */
            @WithDefault("${kafka.bootstrap.servers:localhost:9092}")
            @WithName("bootstrap-servers")
            String bootstrapServers();

            /**
             * Default: {@code all}
             */
            @WithDefault("all")
            String acks();

            /**
             * Kafka producer {@code retries}. Unset by default — deliberately not defaulted to a
             * small number: Kafka's own client default is {@code Integer.MAX_VALUE}, relying on
             * {@code delivery.timeout.ms} (2 minutes by default) to bound total retry time
             * instead. A small explicit {@code retries} value (this property used to default to
             * {@code 3}) makes a brief broker/leader hiccup exhaust retries and fail fast — the
             * event then goes {@code FAILED} and waits for the next backoff-scheduled retry cycle
             * instead of the producer itself riding out the blip within its send window.
             */
            @WithName("retries")
            Optional<Integer> retries();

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

            /**
             * Arbitrary additional Kafka producer properties, applied after every named property
             * above (so a key set here overrides its named counterpart) — for anything not
             * already covered, e.g. {@code security.protocol}, {@code sasl.jaas.config},
             * {@code ssl.truststore.location}, or {@code compression.type}. Empty by default.
             * <p>
             * Example:
             * <pre>
             * outbox.kafka.producer.properties.security.protocol=SASL_SSL
             * outbox.kafka.producer.properties.sasl.jaas.config=...
             * </pre>
             */
            Map<String, String> properties();
        }
    }

    interface Jdbc {
        /**
         * Whether {@code JdbcOutboxRepository} auto-creates the outbox table (and its indexes)
         * at startup. Disable when managing the schema via the Flyway/Liquibase migrations
         * shipped under {@code quarkus-outbox-jdbc/src/main/resources/db/}.
         * Default: {@code true}
         */
        @WithDefault("true")
        @WithName("auto-create-table")
        boolean autoCreateTable();

        /**
         * How long, in seconds, a claimed event's {@code locked_until} lease is held before it
         * becomes eligible for stale-lock recovery. Set on every successful claim as
         * {@code NOW() + leaseDurationSeconds}; a {@code PROCESSING} row whose lease has expired
         * (e.g. the claiming instance crashed mid-publish) is reset back to {@code PENDING} by
         * {@code JdbcOutboxRepository.recoverStaleLocks()}, which {@code OutboxProcessor} calls
         * at the start of every polling cycle.
         * Default: {@code 30}
         */
        @WithDefault("30")
        @WithName("lease-duration-seconds")
        int leaseDurationSeconds();
    }

    interface Mongodb {
        /**
         * Whether {@code MongoOutboxRepository} auto-creates the outbox collection and its
         * indexes at startup.
         * Default: {@code true}
         */
        @WithDefault("true")
        @WithName("auto-create-collection")
        boolean autoCreateCollection();

        /**
         * Name of the MongoDB collection outbox events are stored in.
         * Default: {@code outbox_events}
         */
        @WithDefault("outbox_events")
        @WithName("collection-name")
        String collectionName();

        /**
         * How long, in seconds, a claimed event's {@code lockedUntil} lease is held before it
         * becomes eligible for stale-lock recovery — same semantics as {@link
         * Jdbc#leaseDurationSeconds()}, see there for the full explanation.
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
         * Storage backend to use — {@code jdbc}, {@code mongodb}, or whatever name a storage
         * module on the classpath announces via {@code OutboxStorageBuildItem}, validated by
         * {@code QuarkusCoreBuildSteps.validateRepositoryType} against the storage modules
         * actually present, without them needing to depend on each other.
         * Default: {@code jdbc}
         */
        @WithDefault("jdbc")
        String type();
    }

    interface Metrics {
        /**
         * How often {@code OutboxProcessor} refreshes the {@code outbox.backlog.*} gauges
         * (PENDING/FAILED/DEAD counts, oldest-PENDING age) via the optional
         * {@code OutboxStatsProvider} SPI, as an ISO-8601 duration.
         * <p>
         * Deliberately its own schedule, not tied to {@code outbox.polling.interval}: computing
         * these stats is a {@code GROUP BY} scan of the whole table, which doesn't need to run on
         * every claim cycle the way claiming itself does.
         * Default: {@code PT30S} (every 30 seconds)
         */
        @WithDefault("PT30S")
        @WithName("stats-interval")
        String statsInterval();
    }
}
