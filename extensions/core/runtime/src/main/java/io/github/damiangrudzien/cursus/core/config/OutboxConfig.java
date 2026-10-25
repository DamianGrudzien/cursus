package io.github.damiangrudzien.cursus.core.config;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

import java.time.Duration;
import java.util.Optional;

/**
 * Runtime configuration shared by every outbox module ({@code quarkus.cursus.*}), consumed by
 * {@code OutboxProcessor} and the storage/publisher modules.
 * <p>
 * Module-specific settings live in each module's own config root —
 * {@code quarkus.cursus.jdbc.*}, {@code quarkus.cursus.mongodb.*}, {@code quarkus.cursus.kafka.*},
 * {@code quarkus.cursus.rabbitmq.*} — and the build-time storage and publisher selectors in
 * {@link OutboxBuildTimeConfig}. See the README's
 * configuration reference for the full table of properties and their behavioral effects.
 * Durations accept ISO-8601 ({@code PT5S}) or the short Quarkus form ({@code 5s}, {@code 100ms},
 * {@code 7d}).
 *
 * <pre>
 * # application.properties example
 * quarkus.cursus.enabled=true
 * quarkus.cursus.polling.interval=PT5S
 * quarkus.cursus.polling.batch-size=100
 * quarkus.cursus.retry.max-attempts=10
 * quarkus.cursus.cleanup.enabled=true
 * quarkus.cursus.cleanup.retention=P7D
 * </pre>
 */
@ConfigMapping(prefix = "quarkus.cursus")
@ConfigRoot(phase = ConfigPhase.RUN_TIME)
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
     * Metrics configuration.
     */
    Metrics metrics();

    /**
     * Thresholds of the readiness health check (with {@code quarkus-smallrye-health}).
     */
    Health health();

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
         * for a retry. Per aggregate a claim takes at most
         * {@link Ordering#maxEventsPerAggregate()} consecutive events (a "chain", published one
         * after another), regardless of this value — see {@link #drainMaxDuration()} for how
         * consecutive claims within one scheduled run lift that per-aggregate cap above one chain
         * per {@link #interval()}.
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
         * sends didn't run into {@link Publish#timeout()} — this budget hasn't elapsed,
         * and the application isn't shutting down. The loop continues on <em>any</em> non-empty
         * claim, not only on a full batch: a handful of hot aggregates never fill a batch (each
         * contributes at most one chain per claim), yet are exactly the backlog draining exists
         * for. Partial publish failures don't stop it — a failed event blocks only its own
         * aggregate until its retry backoff elapses — but a cycle that published nothing does,
         * which keeps a broker outage from churning every aggregate's head event through FAILED
         * in one run.
         * <p>
         * This lifts the per-aggregate throughput ceiling from one chain per {@link #interval()}
         * to roughly one chain per cycle round-trip (claim + broker acks + persist), without
         * changing the ordering guarantee: each cycle still claims at most one chain per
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
         * io.github.damiangrudzien.cursus.core.model.OutboxEvent#getRetryCount()}) at which
         * {@code OutboxProcessor} transitions an event to {@code DEAD} instead of scheduling
         * another retry.
         * <p>
         * Together with {@link #baseDelay()} and {@link #maxDelay()} this sets how long a broker
         * may be unreachable before the events claimed meanwhile go {@code DEAD}: every event
         * claimed during an outage fails attempt after attempt, and each one that runs out of
         * attempts then waits for an operator. With the defaults the attempts span about an hour
         * and a half (1 + 2 + 4 + 8 + 15 × 5 minutes between them).
         * Default: {@code 10}
         */
        @WithDefault("10")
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
         * Base backoff delay after a failed publish attempt: the event's {@link
         * io.github.damiangrudzien.cursus.core.model.OutboxEvent#getNextRetryAt()} is
         * {@code now + min(baseDelay * 2^previousFailures, maxDelay)} (exponential backoff,
         * capped by {@link #maxDelay()}). The events after it in its aggregate wait as well.
         * Default: {@code PT1M} (1 minute)
         */
        @WithDefault("PT1M")
        Duration baseDelay();

        /**
         * Upper bound of the backoff delay between two attempts of an event (see
         * {@link #baseDelay()}). Without it the delay doubles without limit, so raising
         * {@link #maxAttempts()} to ride out longer broker outages would leave events (and the
         * aggregates behind them) waiting days between late attempts. Must be at least
         * {@link #baseDelay()}.
         * Default: {@code PT15M} (15 minutes)
         */
        @WithDefault("PT15M")
        Duration maxDelay();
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
         * operator resolves it (e.g. via a requeue — see {@code OutboxAdministration.requeueDeadEvent}).
         * This also means a requeued event can never be reordered behind newer same-aggregate
         * events that already published, since those were blocked the whole time it was DEAD.
         * <p>
         * Setting this to {@code false} means a {@code DEAD} event no longer blocks its
         * aggregate, so later events of the same aggregate keep flowing — trading the ordering
         * guarantee for throughput when a single permanently-failed event shouldn't be allowed to
         * stall everything else for that aggregate. Do not requeue a DEAD
         * event by hand with this set to {@code false} without checking whether newer events of
         * the same aggregate already published — a manual requeue at that point delivers the
         * requeued event out of order.
         * Default: {@code true}
         */
        @WithDefault("true")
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
         * is bounded by {@link Publish#timeout()} as a whole — events not yet handed off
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
         * regardless of {@code quarkus.cursus.polling.batch-size}, instead of letting per-event
         * timeouts stack up to {@code batch-size * timeout} in the worst case. Also used as-is by
         * the built-in publishers' synchronous {@code publish()} method (a single-event call, so
         * there the whole value applies to that one event), to bound the Kafka producer's
         * {@code max.block.ms}, and as the RabbitMQ client's connection, handshake and RPC
         * timeout (a third of it per written frame), so it only needs to be tuned in one place.
         * Default: {@code PT10S}
         */
        @WithDefault("PT10S")
        Duration timeout();
    }

    interface Cleanup {
        /**
         * Whether to automatically delete old PUBLISHED events.
         * Default: {@code true}
         */
        @WithDefault("true")
        boolean enabled();

        /**
         * How long to keep PUBLISHED events (counted from {@code publishedAt}) before deletion.
         * Default: {@code P7D} (7 days)
         */
        @WithDefault("P7D")
        Duration retention();

        /**
         * Whether the same cleanup job also deletes old DEAD events.
         * <p>
         * Disabled by default: a DEAD event is one that was never delivered, so deleting it
         * discards data. Enable this only once you have a dead-letter process (see
         * {@code OutboxDeadEvent}) that captures those events elsewhere.
         * Default: {@code false}
         */
        @WithDefault("false")
        boolean deadEnabled();

        /**
         * How long to keep DEAD events (counted from {@code createdAt}, since a DEAD event has no
         * {@code publishedAt}) before deletion. Only applies when {@link #deadEnabled()} is
         * {@code true}.
         * Default: {@code P30D} (30 days)
         */
        @WithDefault("P30D")
        Duration deadRetention();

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
        int batchSize();

        /**
         * Cron expression or interval for the cleanup job.
         * Default: runs every day at midnight.
         */
        @WithDefault("0 0 0 * * ?")
        String cron();
    }

    interface Health {
        /**
         * Readiness turns DOWN while the oldest {@code PENDING} event is older than this — the
         * outbox has fallen behind (a stuck processor, a broker down for that long). Unset: never
         * DOWN for it. Measured with the backlog gauges, every
         * {@code quarkus.cursus.metrics.stats-interval}. Mind what DOWN readiness does: a
         * broker outage longer than this takes every instance out of the load balancer.
         */
        Optional<Duration> maxOldestPendingAge();

        /**
         * Readiness turns DOWN while there are more {@code DEAD} events than this. Unset: never
         * DOWN for it.
         */
        Optional<Long> maxDead();
    }

    interface Metrics {
        /**
         * How often {@code OutboxProcessor} refreshes the {@code cursus.backlog.*} gauges
         * (PENDING/FAILED/DEAD counts, oldest-PENDING age) via the optional
         * {@code OutboxStatsProvider} SPI, as an ISO-8601 duration.
         * <p>
         * Deliberately its own schedule, not tied to {@code quarkus.cursus.polling.interval}: computing
         * these stats is a {@code GROUP BY} scan of the whole table, which doesn't need to run on
         * every claim cycle the way claiming itself does.
         * Default: {@code PT30S} (every 30 seconds)
         */
        @WithDefault("PT30S")
        String statsInterval();
    }
}
