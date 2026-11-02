package io.github.damiangrudzien.cursus.core.config;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

import java.time.Duration;
import java.util.Optional;

/**
 * Runtime configuration shared by every module ({@code quarkus.cursus.*}). Each module has its own
 * root ({@code quarkus.cursus.jdbc.*}, {@code quarkus.cursus.kafka.*}, ...), and the build-time
 * selectors are in {@link OutboxBuildTimeConfig}.
 */
@ConfigMapping(prefix = "quarkus.cursus")
@ConfigRoot(phase = ConfigPhase.RUN_TIME)
public interface OutboxConfig {

    /**
     * Whether the scheduled jobs run. Doesn't affect {@code publish()}, which keeps storing events.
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
         * How often the polling job runs. A time value, like {@code PT5S} or {@code 5s}.
         */
        @WithDefault("PT5S")
        String interval();

        /**
         * Maximum number of events claimed per cycle, {@code PENDING} and retried {@code FAILED}
         * together.
         */
        @WithDefault("100")
        int batchSize();

        /**
         * How long one scheduled run may keep claiming batches back to back ("draining") instead
         * of waiting for the next {@link #interval()}.
         * <p>
         * Another cycle starts as long as the previous one claimed something, published at least
         * one event, persisted its outcomes normally and stayed within {@link Publish#timeout()}.
         * So a broker outage ends the run, while a failed event only holds back its own aggregate.
         * {@code PT0S} disables draining.
         */
        @WithDefault("PT5S")
        Duration drainMaxDuration();
    }

    interface Retry {
        /**
         * Failed publish attempts after which an event goes {@code DEAD} instead of being retried.
         * <p>
         * With {@link #baseDelay()} and {@link #maxDelay()} this sets how long a broker can be
         * unreachable before events start going {@code DEAD}: about an hour and a half with the
         * defaults.
         */
        @WithDefault("10")
        int maxAttempts();

        /**
         * Whether {@code FAILED} events are retried. If not, a failed attempt goes straight to
         * {@code DEAD}, so that the event is reported instead of waiting in {@code FAILED} forever.
         */
        @WithDefault("true")
        boolean enabled();

        /**
         * Backoff after a failed attempt: {@code min(baseDelay * 2^previousFailures, maxDelay)}.
         * The later events of the aggregate wait as well.
         */
        @WithDefault("PT1M")
        Duration baseDelay();

        /**
         * Upper bound of the backoff (see {@link #baseDelay()}); at least {@link #baseDelay()}.
         */
        @WithDefault("PT15M")
        Duration maxDelay();
    }

    interface Ordering {
        /**
         * Whether a {@code DEAD} event keeps blocking the later events of its aggregate.
         * <p>
         * {@code true} keeps per-aggregate order through a permanent failure: those events wait
         * until an operator resolves the event, e.g. with
         * {@code OutboxAdministration.requeueDeadEvent}. {@code false} lets them flow, trading order
         * for availability: a requeued event then arrives after newer events of its aggregate.
         */
        @WithDefault("true")
        boolean deadBlocksAggregate();

        /**
         * Maximum number of consecutive {@code PENDING} events of one aggregate that a claim may
         * take (a "chain"); at least {@code 1}, which disables chains.
         * <p>
         * A chain is published strictly in order: the next event is sent only after the broker
         * acknowledged the previous one, while chains of different aggregates run concurrently.
         * When an event fails, the rest of its chain goes back to {@code PENDING} without counting
         * an attempt. A whole chain shares {@link Publish#timeout()}, so this value times the
         * broker's round trip should stay well below it.
         */
        @WithDefault("20")
        int maxEventsPerAggregate();
    }

    interface Publish {
        /**
         * How long one cycle waits for the broker's acknowledgements: one deadline shared by the
         * whole batch, not one per event. Events not handed off by then go back to {@code PENDING}.
         * Also bounds the Kafka producer's {@code max.block.ms} and the RabbitMQ client's
         * connection, handshake and RPC timeouts.
         */
        @WithDefault("PT10S")
        Duration timeout();
    }

    interface Cleanup {
        /**
         * Whether old {@code PUBLISHED} events are deleted.
         */
        @WithDefault("true")
        boolean enabled();

        /**
         * How long {@code PUBLISHED} events are kept, counted from {@code publishedAt}.
         */
        @WithDefault("P7D")
        Duration retention();

        /**
         * Whether old {@code DEAD} events are deleted too. Off by default: such an event was never
         * delivered, so enable this only if a dead-letter process has captured it elsewhere.
         */
        @WithDefault("false")
        boolean deadEnabled();

        /**
         * How long {@code DEAD} events are kept, counted from {@code createdAt}.
         */
        @WithDefault("P30D")
        Duration deadRetention();

        /**
         * Maximum number of events deleted in one transaction. The cleanup job repeats until a
         * batch comes back short, so a large backlog is worked off without one huge delete.
         */
        @WithDefault("1000")
        int batchSize();

        /**
         * Cron expression of the cleanup job; by default every day at midnight.
         */
        @WithDefault("0 0 0 * * ?")
        String cron();
    }

    interface Health {
        /**
         * Readiness turns DOWN while the oldest {@code PENDING} event is older than this; unset, it
         * never does. Mind the effect: a broker outage longer than this takes every instance out
         * of the load balancer.
         */
        Optional<Duration> maxOldestPendingAge();

        /**
         * Readiness turns DOWN while there are more {@code DEAD} events than this; unset, it never
         * does.
         */
        Optional<Long> maxDead();
    }

    interface Metrics {
        /**
         * How often the {@code cursus.backlog.*} gauges are refreshed. Separate from
         * {@code polling.interval}, because computing them scans the backlog.
         */
        @WithDefault("PT30S")
        String statsInterval();
    }
}
