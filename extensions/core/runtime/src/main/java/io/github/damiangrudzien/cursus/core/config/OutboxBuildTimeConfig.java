package io.github.damiangrudzien.cursus.core.config;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

/**
 * Build-time outbox configuration ({@code quarkus.cursus.*}) — fixed when the application is
 * built; changing a value requires a rebuild (or a dev-mode restart), and Quarkus warns if a
 * different value is supplied at runtime. Runtime settings are in {@link OutboxConfig}.
 */
@ConfigMapping(prefix = "quarkus.cursus")
@ConfigRoot(phase = ConfigPhase.BUILD_AND_RUN_TIME_FIXED)
public interface OutboxBuildTimeConfig {

    /**
     * Storage backend selection.
     */
    Repository repository();

    /**
     * Broker (publisher) selection.
     */
    Publisher publisher();

    /**
     * The readiness health check.
     */
    Health health();

    /**
     * Trace propagation.
     */
    Tracing tracing();

    interface Tracing {

        /**
         * Whether events carry trace context — only has an effect with {@code quarkus-opentelemetry}
         * in the application: {@code OutboxService.publish()} stores the current context in the
         * event's headers ({@code traceparent}, …), and each send is a {@code PRODUCER} span
         * continuing it, whose context the message carries to its consumers.
         * Default: {@code true}
         */
        @WithDefault("true")
        boolean enabled();
    }

    interface Health {

        /**
         * Whether the "Cursus outbox" readiness check is registered — only has an effect with
         * {@code quarkus-smallrye-health} in the application. It reports the backlog and is UP
         * unless a {@code quarkus.cursus.health.*} threshold is exceeded.
         * Default: {@code true}
         */
        @WithDefault("true")
        boolean enabled();
    }

    interface Publisher {

        /**
         * Which built-in {@code OutboxEventPublisher} implementation is activated: {@code kafka},
         * {@code rabbitmq}, or whatever name a publisher module on the classpath announces via
         * {@code OutboxPublisherBuildItem}. Each publisher module's deployment registers its beans
         * only when its name is selected (unset means {@code kafka}), and
         * {@code QuarkusCoreBuildSteps.validatePublisherType} fails the build if no publisher
         * module on the classpath provides the configured name.
         * Default: {@code kafka}
         */
        @WithDefault("kafka")
        String type();
    }

    interface Repository {

        /**
         * Which built-in {@code OutboxRepository} implementation is activated: {@code jdbc},
         * {@code mongodb}, or whatever name a storage module on the classpath announces via
         * {@code OutboxStorageBuildItem}. Each storage module's deployment registers its beans
         * only when its name is selected (unset means {@code jdbc}), and
         * {@code QuarkusCoreBuildSteps.validateRepositoryType} fails the build if no storage
         * module on the classpath provides the configured name.
         * Default: {@code jdbc}
         */
        @WithDefault("jdbc")
        String type();
    }
}
