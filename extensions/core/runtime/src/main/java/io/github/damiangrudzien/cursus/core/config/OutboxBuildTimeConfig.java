package io.github.damiangrudzien.cursus.core.config;

import io.quarkus.runtime.annotations.ConfigPhase;
import io.quarkus.runtime.annotations.ConfigRoot;
import io.smallrye.config.ConfigMapping;
import io.smallrye.config.WithDefault;

/**
 * Configuration fixed when the application is built ({@code quarkus.cursus.*}). Runtime settings
 * are in {@link OutboxConfig}.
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
         * Whether events carry trace context, with {@code quarkus-opentelemetry} in the application:
         * {@code publish()} stores the current context in the event's headers, and each send is a
         * {@code PRODUCER} span continuing it.
         */
        @WithDefault("true")
        boolean enabled();
    }

    interface Health {

        /**
         * Whether the readiness check is registered, with {@code quarkus-smallrye-health} in the
         * application. It reports the backlog and is UP unless a {@code quarkus.cursus.health.*}
         * threshold is exceeded.
         */
        @WithDefault("true")
        boolean enabled();
    }

    interface Publisher {

        /**
         * Which publisher is active: {@code kafka}, {@code rabbitmq}, or the name of another
         * publisher module. The build fails if no module on the classpath provides it.
         */
        @WithDefault("kafka")
        String type();
    }

    interface Repository {

        /**
         * Which storage is active: {@code jdbc}, {@code mongodb}, or the name of another storage
         * module. The build fails if no module on the classpath provides it.
         */
        @WithDefault("jdbc")
        String type();
    }
}
